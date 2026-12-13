use crate::{Edn, EdnKind, error};
use rtdb_plan::CastTarget;
use rtdb_value::{logical::{IntervalUnit, ListKind, LogicalType, RunEndWidth, ScalarType as S, TimeUnit}, error::Result};

pub(crate) fn target(form: &Edn, options: Option<&Edn>) -> Result<CastTarget> {
    let EdnKind::Tagged { tag, value } = &form.kind else { return Err(error(crate::errors::RTDB_VALUE_INVALID_TYPE, "Cast target requires #xt/type")); };
    if tag != "xt/type" { return Err(error(crate::errors::RTDB_VALUE_INVALID_TYPE, "Cast target requires #xt/type")); }
    if options.is_some_and(|options| options.map().is_none() && !matches!(options.kind, EdnKind::Nil)) { return Err(error(crate::errors::MALFORMED_CAST, "Cast options must be a map")); }
    expression_target(data_type(value)?, options, false)
}

fn expression_target(data_type: LogicalType, options: Option<&Edn>, list_element: bool) -> Result<CastTarget> {
    let (dispatch, encoding) = match data_type {
        LogicalType::RunEndEncoded { value, width } => (*value, Some(width)),
        value => (value, None),
    };
    let target = match dispatch {
        LogicalType::Scalar(S::Decimal { .. }) => {
            let precision = options.and_then(|options| options.option("precision")).filter(|value| !matches!(value.kind, EdnKind::Nil)).map(integer).transpose()?;
            let scale = if precision.is_some() { options.and_then(|options| options.option("scale")).filter(|value| !matches!(value.kind, EdnKind::Nil)).map(integer).transpose()? } else { None };
            CastTarget::decimal_with_rounding(precision, scale, rtdb_lang::DecimalRounding::HalfEven)?
        }
        LogicalType::List { kind: ListKind::List, element } => CastTarget::List(Box::new(expression_target(*element, options, true)?)),
        LogicalType::Scalar(scalar @ (S::Time { .. } | S::Timestamp { .. } | S::Duration(_))) => {
            use rtdb_plan::CastTimezone;
            let target = match scalar {
                S::Time { unit, .. } => CastTarget::Time { unit, precision: None },
                S::Timestamp { unit, timezone: None } => CastTarget::Timestamp { unit, timezone: CastTimezone::Local, precision: None },
                S::Timestamp { unit, timezone: Some(zone) } => CastTarget::Timestamp { unit, timezone: CastTimezone::Explicit(zone), precision: None },
                S::Duration(unit) => CastTarget::Duration { unit, precision: None },
                _ => unreachable!(),
            };
            temporal_precision(target, options)?
        }
        LogicalType::Scalar(S::Interval(_) | S::IntervalMonthDayMicro) => interval_options(options)?,
        nullable @ LogicalType::Maybe(_) if list_element => CastTarget::fixed(nullable),
        logical => match encoding {
            Some(width) => CastTarget::ExplicitLogical(logical.run_end_encoded(width)?),
            None if matches!(logical, LogicalType::Maybe(_)) || logical.unencoded() != logical => {
                CastTarget::ExplicitLogical(logical)
            },
            None => CastTarget::fixed(logical),
        },
    };
    Ok(target)
}

pub(crate) fn interval_constructor(args: &[Edn], multiple: bool) -> Result<Option<CastTarget>> {
    use rtdb_plan::{IntervalField, IntervalQualifier};

    let (start, leading, end, fraction) = match (multiple, args) {
        (false, [_, start, leading, fraction]) => (start, leading, None, fraction),
        (true, [_, start, leading, end, fraction]) => (start, leading, Some(end), fraction),
        _ => return Err(error(crate::errors::RTDB_LANG_ARITY_ERROR, "Invalid interval constructor argument count")),
    };
    if matches!(start.kind, EdnKind::Nil) || matches!(leading.kind, EdnKind::Nil)
        || end.is_some_and(|end| matches!(end.kind, EdnKind::Nil))
    {
        return Ok(None);
    }
    let nonliteral = || error(rtdb_lang::errors::NON_LITERAL_INTERVAL_METADATA, "Interval constructor metadata must be literal");
    let field = |value: &Edn| match &value.kind {
        EdnKind::String(name) => IntervalField::parse(name),
        _ => Err(nonliteral()),
    };
    let start = field(start)?;
    let end = end.map(field).transpose()?;
    let EdnKind::Integer(leading) = leading.kind else { return Err(nonliteral()); };
    let fractional_precision = if matches!(start, IntervalField::Year | IntervalField::Month) {
        None
    } else {
        match fraction.kind {
            EdnKind::Nil => return Ok(None),
            EdnKind::Integer(value) => Some(value),
            _ => return Err(nonliteral()),
        }
    };
    if !(1..=8).contains(&leading) {
        return Err(error(rtdb_lang::errors::INVALID_INTERVAL_PRECISION, "Leading interval precision must be between 1 and 8"));
    }
    let qualifier = IntervalQualifier { start, end, leading_precision: Some(leading), fractional_precision };
    qualifier.validate_units()?;
    Ok(Some(CastTarget::Interval(qualifier)))
}

pub(crate) fn interval_options(options: Option<&Edn>) -> Result<CastTarget> {
    interval_target(options, false)
}

pub(crate) fn interval_alias(options: Option<&Edn>) -> Result<CastTarget> {
    interval_target(options, true)
}

fn interval_target(options: Option<&Edn>, alias: bool) -> Result<CastTarget> {
    use rtdb_lang::{DeferredInterval, DeferredPrecision, IntervalField, IntervalFieldInput};
    let Some(options) = options.filter(|options| !matches!(options.kind, EdnKind::Nil)) else {
        return Ok(CastTarget::IntervalDefault);
    };
    let entries = options.map().ok_or_else(|| error(crate::errors::MALFORMED_CAST, "Cast options must be a map"))?;
    if entries.is_empty() { return Ok(CastTarget::IntervalDefault); }
    let read = |option| options.option(option).filter(|v| !matches!(v.kind, EdnKind::Nil));
    let field = |option| read(option).map(|value| match &value.kind {
        EdnKind::String(name) => IntervalFieldInput::Name(name.clone()),
        _ => IntervalFieldInput::Malformed,
    });
    let start = field("start-field");
    let fractional = read("fractional-precision");
    let fractional = if alias {
        let year_month = start.as_ref().and_then(|field| field.resolve().ok())
            .is_some_and(|field| matches!(field, IntervalField::Year | IntervalField::Month));
        match fractional.filter(|v| !year_month && !matches!(v.kind, EdnKind::Bool(false))) {
            None => None,
            Some(value) => {
                let checked = match value.kind {
                    EdnKind::Character(character) => i64::from(u32::from(character)),
                    _ => deferred_precision(value)?.execution()?,
                };
                Some(DeferredPrecision::Number { planning: checked, execution: Some(checked) })
            },
        }
    } else {
        fractional.map(deferred_precision).transpose()?
    };
    Ok(CastTarget::DeferredInterval(DeferredInterval {
        start,
        end: field("end-field"),
        leading: read("leading-precision").map(deferred_precision).transpose()?,
        fractional,
    }))
}

pub(crate) fn session_timestamp(options: Option<&Edn>) -> Result<CastTarget> {
    use rtdb_plan::CastTimezone;
    if options.is_some_and(|options| options.map().is_none() && !matches!(options.kind, EdnKind::Nil)) { return Err(error(crate::errors::MALFORMED_CAST, "Cast options must be a map")); }
    let unit = options.and_then(|options| options.option("unit")).map(unit).transpose()?.unwrap_or(TimeUnit::Microsecond);
    temporal_precision(CastTarget::Timestamp { unit, timezone: CastTimezone::Session, precision: None }, options)
}

fn temporal_precision(target: CastTarget, options: Option<&Edn>) -> Result<CastTarget> {
    let option = options.and_then(|options| options.option("precision"));
    let Some(option) = option.filter(|v| !matches!(v.kind, EdnKind::Nil | EdnKind::Bool(false))) else {
        return Ok(target);
    };
    target.with_deferred_temporal_precision(deferred_precision(option)?)
}

fn deferred_precision(option: &Edn) -> Result<rtdb_lang::DeferredPrecision> {
    use rtdb_lang::DeferredPrecision;
    Ok(match &option.kind {
        EdnKind::Integer(value) => DeferredPrecision::Number { planning: *value, execution: Some(*value) },
        EdnKind::Float(value) => DeferredPrecision::Number { planning: *value as i64, execution: Some(*value as i64) },
        EdnKind::Decimal(value) => {
            let (planning, checked) = decimal_longs(value)?;
            let execution = checked.and_then(|_| value.parse::<f64>().ok()).map(|value| value as i64);
            DeferredPrecision::Number { planning, execution }
        },
        EdnKind::BigInteger(value) => DeferredPrecision::Number {
            planning: wrapping_decimal_integer(value), execution: value.parse().ok(),
        },
        _ => DeferredPrecision::Malformed,
    })
}

fn wrapping_decimal_integer(text: &str) -> i64 {
    let (negative,digits) = text.strip_prefix('-').map_or((false,text),|digits| (true,digits));
    let value = digits.bytes().fold(0u64,|value,digit| value.wrapping_mul(10).wrapping_add(u64::from(digit - b'0')));
    if negative { value.wrapping_neg() as i64 } else { value as i64 }
}

fn decimal_longs(text: &str) -> Result<(i64, Option<i64>)> {
    use std::str::FromStr;
    let value = bigdecimal::BigDecimal::from_str(text).map_err(|_| error(crate::errors::MALFORMED_CAST, "Invalid decimal option"))?;
    let (coefficient, scale) = value.as_bigint_and_exponent();
    let digits = coefficient.to_string();
    if scale >= 0 {
        if scale as u64 >= digits.trim_start_matches('-').len() as u64 { return Ok((0, Some(0))); }
        let truncated = &digits[..digits.len() - scale as usize];
        return Ok((wrapping_decimal_integer(truncated), truncated.parse().ok()));
    }
    if digits == "0" { return Ok((0, Some(0))); }
    let exponent = scale.unsigned_abs();
    let planning = if exponent < 64 {
        wrapping_decimal_integer(&digits).wrapping_mul(10i64.wrapping_pow(exponent as u32))
    } else { 0 };
    let execution = u32::try_from(exponent).ok().and_then(|exponent| 10i64.checked_pow(exponent))
        .zip(digits.parse::<i64>().ok()).and_then(|(factor, coefficient)| coefficient.checked_mul(factor));
    Ok((planning, execution))
}

fn option_text(form: &Edn) -> Result<String> {
    match &form.kind {
        EdnKind::Tagged { tag, value } => Ok(format!("#{tag} {}", option_text(value)?)),
        EdnKind::AnonymousFunction(value) => Ok(format!("#{}", option_text(value)?)),
        EdnKind::Vector(values) | EdnKind::List(values) | EdnKind::Set(values) => {
            let (open,close) = match &form.kind { EdnKind::Vector(_) => ("[","]"), EdnKind::List(_) => ("(",")"), _ => ("#{","}") };
            Ok(format!("{open}{}{close}",values.iter().map(option_text).collect::<Result<Vec<_>>>()?.join(" ")))
        }
        EdnKind::Map(fields) => Ok(format!("{{{}}}", fields.iter().map(|(key,value)| Ok(format!("{} {}", option_text(key)?,option_text(value)?))).collect::<Result<Vec<_>>>()?.join(", "))),
        _ => field_text(form,true),
    }
}

fn integer(form: &Edn) -> Result<i64> {
    if let EdnKind::Integer(value) = form.kind { Ok(value) } else { Err(error(crate::errors::MALFORMED_CAST, "Type and cast numeric options require integers")) }
}

fn unit(form: &Edn) -> Result<TimeUnit> {
    match form.keyword() {
        Some("second") => Ok(TimeUnit::Second), Some("milli") => Ok(TimeUnit::Millisecond),
        Some("micro") => Ok(TimeUnit::Microsecond), Some("nano") => Ok(TimeUnit::Nanosecond),
        _ => Err(error(crate::errors::RTDB_VALUE_INVALID_TYPE, "Unknown temporal unit")),
    }
}

pub(crate) fn data_type(form: &Edn) -> Result<LogicalType> {
    if let EdnKind::Tagged { tag, value } = &form.kind {
        return if tag == "xt/type" { data_type(value) } else { Err(error(crate::errors::RTDB_VALUE_INVALID_TYPE, "Nested type tags require #xt/type")) };
    }
    if let EdnKind::Set(legs) = &form.kind { return Ok(LogicalType::from_legs(legs.iter().map(data_type).collect::<Result<Vec<_>>>()?)); }
    let (head, args) = match &form.kind {
        EdnKind::Keyword(head) => (head.as_str(), &[][..]),
        EdnKind::Vector(values) => {
            let (head, args) = values.split_first().ok_or_else(|| error(crate::errors::RTDB_VALUE_INVALID_TYPE, "Empty type specification"))?;
            (head.keyword().ok_or_else(|| error(crate::errors::RTDB_VALUE_INVALID_TYPE, "Type specification requires a keyword"))?, args)
        }
        _ => return Err(error(crate::errors::RTDB_VALUE_INVALID_TYPE, "Type specification requires a keyword, vector, or set")),
    };
    let arg = |index| args.get(index).ok_or_else(|| error(crate::errors::RTDB_VALUE_INVALID_TYPE, "Type specification is missing an argument"));
    let scalar = match head {
        "null" => return Ok(LogicalType::Null), "nothing" => return Ok(LogicalType::Nothing),
        "?" => {
            let inner = data_type(&Edn { span: form.span, kind: EdnKind::Vector(args.to_vec()) })?;
            return Ok(inner.maybe());
        }
        "list" | "set" => return Ok(LogicalType::List { kind: if head == "list" { ListKind::List } else { ListKind::Set }, element: Box::new(data_type(arg(0)?)?) }),
        "struct" => {
            let fields = match args.first().map(|value| &value.kind) {
                None | Some(EdnKind::Nil) => &[][..],
                Some(EdnKind::Map(fields)) => fields.as_slice(),
                _ => return Err(error(crate::errors::RTDB_VALUE_INVALID_TYPE, "Struct fields require a map")),
            };
            return Ok(LogicalType::Struct(fields.iter().map(|(name, value)| Ok((field_name(name)?, data_type(value)?))).collect::<Result<_>>()?));
        }
        "map" => {
            let element = args.last().ok_or_else(|| error(crate::errors::RTDB_VALUE_INVALID_TYPE, "Map type requires its entry type"))?;
            let sorted = args.len() > 1 && args[0].option("sorted?").is_some_and(|value| !matches!(value.kind, EdnKind::Nil | EdnKind::Bool(false)));
            return Ok(LogicalType::List { kind: ListKind::Map { sorted }, element: Box::new(data_type(element)?) });
        }
        "ree" | "ree-i16" | "ree-i64" => return data_type(arg(0)?)?.run_end_encoded(match head { "ree-i16" => RunEndWidth::I16, "ree-i64" => RunEndWidth::I64, _ => RunEndWidth::I32 }),
        "tstz-range" => return Ok(LogicalType::List { kind: ListKind::TimestampTzRange, element: Box::new(LogicalType::Scalar(S::Timestamp { unit: TimeUnit::Microsecond, timezone: Some("UTC".into()) })) }),
        "bool" => S::Bool, "i8" => S::I8, "i16" => S::I16, "i32" => S::I32, "i64" => S::I64,
        "f32" => S::F32, "f64" => S::F64, "utf8" => S::Utf8, "varbinary" => S::Binary,
        "keyword" => S::Keyword, "uuid" => S::Uuid, "uri" => S::Uri,
        "oid" => S::Oid, "regclass" => S::RegClass, "regproc" => S::RegProc,
        "iid" => S::FixedSizeBinary(16),
        "fixed-size-binary" => S::FixedSizeBinary(i32::try_from(integer(arg(0)?)?).map_err(|_| error(crate::errors::RTDB_VALUE_INVALID_TYPE, "Fixed binary width exceeds signed 32 bits"))?),
        "decimal" => S::Decimal {
            precision: i32::try_from(integer(arg(0)?)?).map_err(|_| error(crate::errors::RTDB_VALUE_INVALID_TYPE, "Decimal precision exceeds signed 32 bits"))?,
            scale: i32::try_from(integer(arg(1)?)?).map_err(|_| error(crate::errors::RTDB_VALUE_INVALID_TYPE, "Decimal scale exceeds signed 32 bits"))?,
            bit_width: integer(arg(2)?)?.try_into().map_err(|_| error(crate::errors::RTDB_VALUE_INVALID_TYPE, "Invalid decimal bit width"))?,
        },
        "date" => match arg(0)?.keyword() { Some("day") => S::DateDay, Some("milli") => S::DateMilli, _ => return Err(error(crate::errors::RTDB_VALUE_INVALID_TYPE, "Unknown date unit")) },
        "timestamp-local" => S::Timestamp { unit: unit(arg(0)?)?, timezone: None },
        "instant" => S::Timestamp { unit: TimeUnit::Microsecond, timezone: Some("UTC".into()) },
        "timestamp-tz" => {
            let EdnKind::String(timezone) = &arg(1)?.kind else { return Err(error(crate::errors::RTDB_VALUE_INVALID_TYPE, "Timezone requires a string")); };
            S::Timestamp { unit: unit(arg(0)?)?, timezone: Some(timezone.clone()) }
        }
        "duration" => S::Duration(unit(arg(0)?)?),
        "time-local" => { let unit = unit(arg(0)?)?; S::Time { unit, bit_width: if unit >= TimeUnit::Microsecond { 64 } else { 32 } } }
        "interval" => match arg(0)?.keyword() {
            Some("year-month") => S::Interval(IntervalUnit::YearMonth), Some("day-time") => S::Interval(IntervalUnit::DayTime),
            Some("month-day-nano") => S::Interval(IntervalUnit::MonthDayNano), Some("month-day-micro") => S::IntervalMonthDayMicro,
            _ => return Err(error(crate::errors::RTDB_VALUE_INVALID_TYPE, "Unknown interval unit")),
        },
        _ => return Err(error(crate::errors::RTDB_VALUE_INVALID_TYPE, format!("Unsupported cast type {head}"))),
    };
    scalar.validate()?;
    Ok(LogicalType::Scalar(scalar))
}

pub(crate) fn field_name(form: &Edn) -> Result<String> {
    field_text(form, false)
}

fn field_text(form: &Edn, readable: bool) -> Result<String> {
    Ok(match &form.kind {
        EdnKind::String(value) if readable => {
            let mut result = String::from("\"");
            for ch in value.chars() { match ch {
                '\"' => result.push_str("\\\""), '\\' => result.push_str("\\\\"), '\n' => result.push_str("\\n"), '\r' => result.push_str("\\r"),
                '\t' => result.push_str("\\t"), '\u{8}' => result.push_str("\\b"), '\u{c}' => result.push_str("\\f"), ch => result.push(ch),
            } }
            result.push('\"'); result
        }
        EdnKind::String(value) | EdnKind::Symbol(value) => value.clone(),
        EdnKind::Keyword(value) => format!(":{value}"),
        EdnKind::Integer(value) => value.to_string(),
        EdnKind::Float(value) => match () {
            () if readable && value.is_nan() => "##NaN".into(),
            () if readable && *value == f64::INFINITY => "##Inf".into(),
            () if readable && *value == f64::NEG_INFINITY => "##-Inf".into(),
            () => rtdb_value::float_text::java_f64_text(*value),
        },
        EdnKind::BigInteger(value) => {
            use std::str::FromStr;
            let mut text = num_bigint::BigInt::from_str(value).map_err(|_| error(crate::errors::RTDB_VALUE_INVALID_TYPE, "Invalid integer field name"))?.to_string();
            if readable { text.push('N'); } text
        }
        EdnKind::Decimal(value) => {
            let mut text = decimal_field_text(value)?;
            if readable { text.push('M'); } text
        }
        EdnKind::Bool(value) => value.to_string(),
        EdnKind::Nil => if readable { "nil".into() } else { String::new() },
        EdnKind::Character(value) if readable => match value {
            '\n' => "\\newline".into(), ' ' => "\\space".into(), '\t' => "\\tab".into(), '\r' => "\\return".into(),
            '\u{8}' => "\\backspace".into(), '\u{c}' => "\\formfeed".into(), ch => format!("\\{ch}"),
        },
        EdnKind::Character(value) => value.to_string(),
        EdnKind::Vector(values) | EdnKind::List(values) | EdnKind::Set(values) => {
            let (open, close) = match &form.kind { EdnKind::Vector(_) => ("[", "]"), EdnKind::List(_) => ("(", ")"), _ => ("#{", "}") };
            format!("{open}{}{close}", values.iter().map(|value| field_text(value, true)).collect::<Result<Vec<_>>>()?.join(" "))
        }
        EdnKind::Map(fields) => format!("{{{}}}", fields.iter().map(|(key, value)| Ok(format!("{} {}", field_text(key, true)?, field_text(value, true)?))).collect::<Result<Vec<_>>>()?.join(", ")),
        _ => return Err(error(crate::errors::RTDB_VALUE_INVALID_TYPE, "Object-valued struct field names require their reader-specific string representation")),
    })
}

fn decimal_field_text(text: &str) -> Result<String> {
    use std::str::FromStr;
    let value = bigdecimal::BigDecimal::from_str(text).map_err(|_| error(crate::errors::RTDB_VALUE_INVALID_TYPE, "Invalid decimal field name"))?;
    let (coefficient, scale) = value.as_bigint_and_exponent();
    let raw = coefficient.to_string();
    let (sign, digits) = raw.strip_prefix('-').map_or(("", raw.as_str()), |digits| ("-", digits));
    let exponent = i64::try_from(digits.len()).map_err(|_| error(crate::errors::RTDB_VALUE_INVALID_TYPE, "Decimal field name exceeds addressable memory"))? - 1 - scale;
    if scale < 0 || exponent < -6 {
        let fraction = if digits.len() > 1 { format!(".{}", &digits[1..]) } else { String::new() };
        return Ok(format!("{sign}{}{fraction}E{}{exponent}", &digits[..1], if exponent >= 0 { "+" } else { "" }));
    }
    let point = digits.len() as i64 - scale;
    if point <= 0 { Ok(format!("{sign}0.{}{digits}", "0".repeat((-point) as usize))) }
    else if scale == 0 { Ok(raw) }
    else { Ok(format!("{sign}{}.{}", &digits[..point as usize], &digits[point as usize..])) }
}

#[cfg(test)]
mod tests {
    use rtdb_value::ordered::StructFields;
    use super::*;
    

    fn parse(source: &str) -> LogicalType { data_type(&crate::read(source).unwrap()).unwrap() }

    #[test]
    fn nested_tagged_struct_and_map_types_preserve_names_nullability_and_sort_metadata() {
        let element = LogicalType::Struct(StructFields::from([
            ("key".into(), LogicalType::Scalar(S::Utf8)), ("value".into(), LogicalType::Scalar(S::I64).maybe()),
        ]));
        assert_eq!(parse("[:map [:struct {key :utf8 \"value\" [:? :i64]}]]"), LogicalType::List { kind: ListKind::Map { sorted: false }, element: Box::new(element.clone()) });
        assert_eq!(parse("[:map {:sorted? :truthy} #xt/type [:struct {\"key\" #xt/type :utf8 \"value\" [:? :i64]}]]"), LogicalType::List { kind: ListKind::Map { sorted: true }, element: Box::new(element) });
        assert_eq!(parse("[:struct {:named :bool nil :null 12 :i32}]"), LogicalType::Struct(StructFields::from([
            (":named".into(), LogicalType::Scalar(S::Bool)), ("".into(), LogicalType::Null), ("12".into(), LogicalType::Scalar(S::I32)),
        ])));
    }

    #[test]
    fn type_forms_retain_run_end_child_layouts_and_outer_width_replacement() {
        let child = LogicalType::Scalar(S::I64).maybe().run_end_encoded(RunEndWidth::I16).unwrap();
        assert_eq!(parse("[:ree-i64 [:ree [:list [:ree-i16 [:? :i64]]]]]"), LogicalType::list(child).run_end_encoded(RunEndWidth::I64).unwrap());
        assert_eq!(parse("[:? :ree-i16 :i64]"), LogicalType::Scalar(S::I64).maybe().run_end_encoded(RunEndWidth::I16).unwrap());
        for source in ["[:ree :null]", "[:ree :nothing]", "[:? [:list :i64]]", "[:fixed-size-list 2 :i64]"] {
            assert!(data_type(&crate::read(source).unwrap()).is_err(), "{source}");
        }
    }

    #[test]
    fn fixed_binary_and_range_aliases_keep_reference_types() {
        assert_eq!(parse(":iid"), parse("[:fixed-size-binary 16]"));
        assert_eq!(parse(":tstz-range"), parse("[:tstz-range]"));
        assert_eq!(parse(":tstz-range"), LogicalType::List { kind: ListKind::TimestampTzRange, element: Box::new(parse(":instant")) });
        for source in ["[:fixed-size-binary -1]", "[:fixed-size-binary 2147483648]", "[:map]"] {
            assert!(data_type(&crate::read(source).unwrap()).is_err(), "{source}");
        }
    }

    #[test]
    fn struct_field_key_printing_retains_edn_readable_children_and_java_numeric_text() {
        for (source, expected) in [
            ("nil", ""), ("1.0", "1.0"), ("1.00M", "1.00"), ("1E+9M", "1E+9"), ("0.0000001M", "1E-7"),
            ("[nil \"x\\n\" 12N 1.00M ##Inf]", "[nil \"x\\n\" 12N 1.00M ##Inf]"),
            ("{:a [1 2] \"b\" true}", "{:a [1 2], \"b\" true}"),
            ("012N", "10"), ("0xFFN", "255"), ("-16rFFN", "-255"), ("+2R101N", "5"),
            ("[012N 0xFFN -16rFFN]", "[10N 255N -255N]"),
        ] { assert_eq!(field_name(&crate::read(source).unwrap()).unwrap(), expected, "{source}"); }
        assert_eq!(parse("[:struct {012N :i64 [0xFFN] :bool}]"), LogicalType::Struct(StructFields::from([
            ("10".into(), LogicalType::Scalar(S::I64)), ("[255N]".into(), LogicalType::Scalar(S::Bool)),
        ])));
    }
}

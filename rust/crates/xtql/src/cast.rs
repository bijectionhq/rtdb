#[path = "cast_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cast_step;

use crate::{Edn, EdnKind, error, xtql_step};
use cast_step::{Fraction, Whole};
use rtdb_plan::{CastTarget, CastTimezone, IntervalField, IntervalQualifier, SourceSpan};
use {rtdb_storage_encoding::logical::{IntervalUnit, ListKind, LogicalType, RunEndWidth, ScalarType as S, TimeUnit}, rtdb_value::error::{Anomaly, Result}};

fn invalid_type(message: impl rtdb_value::error::Wording) -> Anomaly {
    error(crate::errors::RTDB_VALUE_INVALID_TYPE, message)
}

fn is_nil(form: &Edn) -> bool {
    matches!(form.kind, EdnKind::Nil)
}

fn is_given(form: &Edn) -> bool {
    cast_step::is_given(is_nil(form), matches!(form.kind, EdnKind::Bool(false)))
}

/// The option `name`, unless it is null.
fn stated<'a>(options: Option<&'a Edn>, name: &str) -> Option<&'a Edn> {
    options.and_then(|options| options.option(name)).filter(|value| !is_nil(value))
}

fn check_options(options: Option<&Edn>) -> Result<()> {
    if cast_step::options_formed(options.map(|options| (options.map().is_some(), is_nil(options)))) { return Ok(()); }
    Err(error(crate::errors::MALFORMED_CAST, "Cast options must be a map"))
}

pub(crate) fn target(form: &Edn, options: Option<&Edn>) -> Result<CastTarget> {
    let EdnKind::Tagged { tag, value } = &form.kind else { return Err(invalid_type("Cast target requires #xt/type")); };
    if tag != "xt/type" { return Err(invalid_type("Cast target requires #xt/type")); }
    check_options(options)?;
    expression_target(data_type(value)?, options, false)
}

fn expression_target(data_type: LogicalType, options: Option<&Edn>, list_element: bool) -> Result<CastTarget> {
    let (dispatch, encoding) = target_layout(data_type);
    match dispatch {
        LogicalType::Scalar(scalar) => scalar_target(scalar, encoding, options),
        LogicalType::List { kind: ListKind::List, element } => Ok(CastTarget::List(Box::new(expression_target(*element, options, true)?))),
        nullable @ LogicalType::Maybe(_) if list_element => Ok(CastTarget::fixed(nullable)),
        logical => layout_target(logical, encoding),
    }
}

fn target_layout(data_type: LogicalType) -> (LogicalType, Option<RunEndWidth>) {
    match data_type {
        LogicalType::RunEndEncoded { value, width } => (*value, Some(width)),
        value => (value, None),
    }
}

fn scalar_target(scalar: S, encoding: Option<RunEndWidth>, options: Option<&Edn>) -> Result<CastTarget> {
    match scalar {
        S::Decimal { .. } => decimal_target(options),
        S::Interval(_) | S::IntervalMonthDayMicro => interval_options(options),
        scalar => temporal_or_fixed(scalar, encoding, options),
    }
}

fn temporal_or_fixed(scalar: S, encoding: Option<RunEndWidth>, options: Option<&Edn>) -> Result<CastTarget> {
    match scalar {
        S::Time { unit, .. } => temporal_precision(CastTarget::Time { unit, precision: None }, options),
        S::Timestamp { unit, timezone } => {
            let timezone = timezone.map_or(CastTimezone::Local, CastTimezone::Explicit);
            temporal_precision(CastTarget::Timestamp { unit, timezone, precision: None }, options)
        }
        S::Duration(unit) => temporal_precision(CastTarget::Duration { unit, precision: None }, options),
        scalar => layout_target(LogicalType::Scalar(scalar), encoding),
    }
}

/// A target that keeps the layout of its type where the type says one.
fn layout_target(logical: LogicalType, encoding: Option<RunEndWidth>) -> Result<CastTarget> {
    if let Some(width) = encoding { return Ok(CastTarget::ExplicitLogical(logical.run_end_encoded(width)?)); }
    let nullable = matches!(logical, LogicalType::Maybe(_));
    if cast_step::keeps_layout(nullable, logical.unencoded() != logical) { return Ok(CastTarget::ExplicitLogical(logical)); }
    Ok(CastTarget::fixed(logical))
}

/// A scale without a precision says nothing, and is not read.
fn decimal_target(options: Option<&Edn>) -> Result<CastTarget> {
    let precision = stated(options, "precision").map(integer).transpose()?;
    let scale = precision.and_then(|_| stated(options, "scale")).map(integer).transpose()?;
    CastTarget::decimal(precision, scale)
}

fn invalid_arity() -> Anomaly {
    error(crate::errors::RTDB_LANG_ARITY_ERROR, "Invalid interval constructor argument count")
}

fn nonliteral() -> Anomaly {
    error(rtdb_lang::errors::NON_LITERAL_INTERVAL_METADATA, "Interval constructor metadata must be literal")
}

/// The arguments of an interval constructor behind its value.
struct Constructor<'a> { start: &'a Edn, leading: &'a Edn, end: Option<&'a Edn>, fraction: &'a Edn }

impl<'a> Constructor<'a> {
    fn of(args: &'a [Edn], multiple: bool) -> Result<Self> {
        if !xtql_step::interval_arity_valid(multiple, args.len()) { return Err(invalid_arity()); }
        match args {
            [_, start, leading, fraction] => Ok(Self { start, leading, end: None, fraction }),
            [_, start, leading, end, fraction] => Ok(Self { start, leading, end: Some(end), fraction }),
            _ => Err(invalid_arity()),
        }
    }

    fn lacks_part(&self) -> bool {
        cast_step::lacks_part(is_nil(self.start), is_nil(self.leading), self.end.map(is_nil))
    }

    fn fraction(&self, start: IntervalField) -> Fraction {
        cast_step::fraction(is_year_month(start), is_nil(self.fraction), written_integer(self.fraction))
    }
}

pub(crate) fn interval_constructor(args: &[Edn], multiple: bool) -> Result<Option<CastTarget>> {
    let written = Constructor::of(args, multiple)?;
    if written.lacks_part() { return Ok(None); }
    let start = interval_field(written.start)?;
    let end = written.end.map(interval_field).transpose()?;
    let leading = written_integer(written.leading).ok_or_else(nonliteral)?;
    constructor_target(start, end, leading, written.fraction(start))
}

fn constructor_target(start: IntervalField, end: Option<IntervalField>, leading: i64, fraction: Fraction) -> Result<Option<CastTarget>> {
    let fractional_precision = match fraction {
        Fraction::Unused => None,
        Fraction::Null => return Ok(None),
        Fraction::Digits(digits) => Some(digits),
        Fraction::Malformed => return Err(nonliteral()),
    };
    check_leading_precision(leading)?;
    let qualifier = IntervalQualifier { start, end, leading_precision: Some(leading), fractional_precision };
    qualifier.validate_units()?;
    Ok(Some(CastTarget::Interval(qualifier)))
}

fn check_leading_precision(leading: i64) -> Result<()> {
    if xtql_step::interval_leading_precision_valid(leading) { return Ok(()); }
    Err(error(rtdb_lang::errors::INVALID_INTERVAL_PRECISION, "Leading interval precision must be between 1 and 8"))
}

fn is_year_month(field: IntervalField) -> bool {
    matches!(field, IntervalField::Year | IntervalField::Month)
}

fn interval_field(form: &Edn) -> Result<IntervalField> {
    match &form.kind {
        EdnKind::String(name) => IntervalField::parse(name),
        _ => Err(nonliteral()),
    }
}

pub(crate) fn interval_options(options: Option<&Edn>) -> Result<CastTarget> {
    interval_target(options, false)
}

pub(crate) fn interval_alias(options: Option<&Edn>) -> Result<CastTarget> {
    interval_target(options, true)
}

fn interval_target(options: Option<&Edn>, alias: bool) -> Result<CastTarget> {
    check_options(options)?;
    if options.and_then(Edn::map).is_none_or(<[_]>::is_empty) { return Ok(CastTarget::IntervalDefault); }
    let start = field_input(options, "start-field");
    let fractional = stated(options, "fractional-precision");
    let read = if alias { alias_fraction(start.as_ref(), fractional) } else { fractional.map(deferred_precision).transpose() };
    let fractional = read?;
    Ok(CastTarget::DeferredInterval(rtdb_lang::DeferredInterval {
        start,
        end: field_input(options, "end-field"),
        leading: stated(options, "leading-precision").map(deferred_precision).transpose()?,
        fractional,
    }))
}

fn field_input(options: Option<&Edn>, name: &str) -> Option<rtdb_lang::IntervalFieldInput> {
    use rtdb_lang::IntervalFieldInput;
    stated(options, name).map(|value| match &value.kind {
        EdnKind::String(name) => IntervalFieldInput::Name(name.clone()),
        _ => IntervalFieldInput::Malformed,
    })
}

/// The alias reads its fractional precision at once, so planning and execution hold one number.
fn alias_fraction(start: Option<&rtdb_lang::IntervalFieldInput>, fractional: Option<&Edn>) -> Result<Option<rtdb_lang::DeferredPrecision>> {
    let year_month = start.is_some_and(|field| field.resolve().is_ok_and(is_year_month));
    let read = |value: &&Edn| cast_step::alias_reads_fraction(year_month, matches!(value.kind, EdnKind::Bool(false)));
    let checked = fractional.filter(read).map(checked_precision).transpose()?;
    Ok(checked.map(|checked| rtdb_lang::DeferredPrecision::Number { planning: checked, execution: Some(checked) }))
}

fn checked_precision(value: &Edn) -> Result<i64> {
    match value.kind {
        EdnKind::Character(character) => Ok(i64::from(u32::from(character))),
        _ => deferred_precision(value)?.execution(),
    }
}

pub(crate) fn session_timestamp(options: Option<&Edn>) -> Result<CastTarget> {
    check_options(options)?;
    let unit = options.and_then(|options| options.option("unit")).map(unit).transpose()?.unwrap_or(TimeUnit::Microsecond);
    temporal_precision(CastTarget::Timestamp { unit, timezone: CastTimezone::Session, precision: None }, options)
}

fn temporal_precision(target: CastTarget, options: Option<&Edn>) -> Result<CastTarget> {
    let Some(option) = stated(options, "precision").filter(|value| is_given(value)) else {
        return Ok(target);
    };
    target.with_deferred_temporal_precision(deferred_precision(option)?)
}

fn integer_precision(value: &str) -> rtdb_lang::DeferredPrecision {
    rtdb_lang::DeferredPrecision::Number {
        planning: wrapping_decimal_integer(value), execution: value.parse().ok(),
    }
}

fn deferred_precision(option: &Edn) -> Result<rtdb_lang::DeferredPrecision> {
    use rtdb_lang::DeferredPrecision;
    Ok(match &option.kind {
        EdnKind::Integer(value) => DeferredPrecision::Number { planning: *value, execution: Some(*value) },
        EdnKind::Float(value) => DeferredPrecision::Number { planning: *value as i64, execution: Some(*value as i64) },
        EdnKind::Decimal(value) => decimal_precision(value)?,
        EdnKind::BigInteger(value) => integer_precision(value),
        _ => DeferredPrecision::Malformed,
    })
}

fn decimal_precision(text: &str) -> Result<rtdb_lang::DeferredPrecision> {
    let (planning, checked) = decimal_longs(text)?;
    let execution = checked.and_then(|_| text.parse::<f64>().ok()).map(|value| value as i64);
    Ok(rtdb_lang::DeferredPrecision::Number { planning, execution })
}

fn wrapping_decimal_integer(text: &str) -> i64 {
    let (negative,digits) = text.strip_prefix('-').map_or((false,text),|digits| (true,digits));
    let value = digits.bytes().fold(0u64,|value,digit| cast_step::with_digit(value, digit - b'0'));
    if negative { value.wrapping_neg() as i64 } else { value as i64 }
}

fn invalid_decimal_option() -> Anomaly {
    error(crate::errors::MALFORMED_CAST, "Invalid decimal option")
}

/// The integer part of a decimal as planning wraps it, and as execution checks it.
fn decimal_longs(text: &str) -> Result<(i64, Option<i64>)> {
    use std::str::FromStr;
    let value = bigdecimal::BigDecimal::from_str(text).map_err(|_| invalid_decimal_option())?;
    let (coefficient, scale) = value.as_bigint_and_exponent();
    let digits = coefficient.to_string();
    match cast_step::whole(digits.trim_start_matches('-').len(), digits == "0", scale) {
        Whole::Zero => Ok((0, Some(0))),
        Whole::Without(last) => truncated_longs(&digits, last),
        Whole::Times(power) => Ok(raised_longs(&digits, power)),
    }
}

fn truncated_longs(digits: &str, last: usize) -> Result<(i64, Option<i64>)> {
    let truncated = digits.len().checked_sub(last).and_then(|kept| digits.get(..kept)).ok_or_else(invalid_decimal_option)?;
    Ok((wrapping_decimal_integer(truncated), truncated.parse().ok()))
}

fn raised_longs(digits: &str, power: u64) -> (i64, Option<i64>) {
    let power = cast_step::kept_power(power);
    let planning = power.map_or(0, |power| wrapping_decimal_integer(digits).wrapping_mul(10i64.wrapping_pow(power)));
    let factor = power.and_then(|power| 10i64.checked_pow(power));
    (planning, cast_step::exact_product(digits.parse().ok(), factor))
}

fn written_integer(form: &Edn) -> Option<i64> {
    if let EdnKind::Integer(value) = form.kind { Some(value) } else { None }
}

fn integer(form: &Edn) -> Result<i64> {
    written_integer(form).ok_or_else(|| error(crate::errors::MALFORMED_CAST, "Type and cast numeric options require integers"))
}

fn unit(form: &Edn) -> Result<TimeUnit> {
    match form.keyword() {
        Some("second") => Ok(TimeUnit::Second), Some("milli") => Ok(TimeUnit::Millisecond),
        Some("micro") => Ok(TimeUnit::Microsecond), Some("nano") => Ok(TimeUnit::Nanosecond),
        _ => Err(invalid_type("Unknown temporal unit")),
    }
}

fn nested_type(tag: &str, value: &Edn) -> Result<LogicalType> {
    if tag != "xt/type" { return Err(invalid_type("Nested type tags require #xt/type")); }
    data_type(value)
}

pub(crate) fn data_type(form: &Edn) -> Result<LogicalType> {
    match &form.kind {
        EdnKind::Tagged { tag, value } => nested_type(tag, value),
        EdnKind::Set(legs) => Ok(LogicalType::from_legs(legs.iter().map(data_type).collect::<Result<Vec<_>>>()?)),
        EdnKind::Keyword(head) => TypeForm { span: form.span, head, args: &[] }.logical(),
        EdnKind::Vector(values) => TypeForm::of(form.span, values)?.logical(),
        _ => Err(invalid_type("Type specification requires a keyword, vector, or set")),
    }
}

/// The types that a keyword alone names.
const NAMED_SCALARS: [(&str, S); 16] = [
    ("bool", S::Bool), ("i8", S::I8), ("i16", S::I16), ("i32", S::I32), ("i64", S::I64),
    ("f32", S::F32), ("f64", S::F64), ("utf8", S::Utf8), ("varbinary", S::Binary),
    ("keyword", S::Keyword), ("uuid", S::Uuid), ("uri", S::Uri),
    ("oid", S::Oid), ("regclass", S::RegClass), ("regproc", S::RegProc),
    ("iid", S::FixedSizeBinary(16)),
];

fn utc_timestamp() -> S {
    S::Timestamp { unit: TimeUnit::Microsecond, timezone: Some("UTC".into()) }
}

/// A type as a keyword and its arguments.
struct TypeForm<'a> { span: SourceSpan, head: &'a str, args: &'a [Edn] }

impl<'a> TypeForm<'a> {
    fn of(span: SourceSpan, values: &'a [Edn]) -> Result<Self> {
        let (head, args) = values.split_first().ok_or_else(|| invalid_type("Empty type specification"))?;
        let head = head.keyword().ok_or_else(|| invalid_type("Type specification requires a keyword"))?;
        Ok(Self { span, head, args })
    }

    fn arg(&self, index: usize) -> Result<&'a Edn> {
        self.args.get(index).ok_or_else(|| invalid_type("Type specification is missing an argument"))
    }

    fn logical(&self) -> Result<LogicalType> {
        match self.head {
            "?" => Ok(data_type(&Edn { span: self.span, kind: EdnKind::Vector(self.args.to_vec()) })?.maybe()),
            "tstz-range" => Ok(LogicalType::List { kind: ListKind::TimestampTzRange, element: Box::new(LogicalType::Scalar(utc_timestamp())) }),
            head => self.container(cast_step::container(head == "list", head == "set", head == "struct", head == "map")),
        }
    }

    fn container(&self, kind: cast_step::Container) -> Result<LogicalType> {
        use cast_step::Container;
        match kind {
            Container::List => list_of(ListKind::List, self.arg(0)?),
            Container::Set => list_of(ListKind::Set, self.arg(0)?),
            Container::Struct => self.structure(),
            Container::Map => self.map(),
            Container::Other => self.leaf(),
        }
    }

    fn leaf(&self) -> Result<LogicalType> {
        match self.head {
            "null" => Ok(LogicalType::Null),
            "nothing" => Ok(LogicalType::Nothing),
            head => self.encoded_leaf(head),
        }
    }

    fn encoded_leaf(&self, head: &str) -> Result<LogicalType> {
        let width = match cast_step::run_width(head == "ree", head == "ree-i16", head == "ree-i64") {
            Some(cast_step::Width::Narrow) => RunEndWidth::I16,
            Some(cast_step::Width::Wide) => RunEndWidth::I64,
            Some(cast_step::Width::Standard) => RunEndWidth::I32,
            None => return self.scalar(),
        };
        data_type(self.arg(0)?)?.run_end_encoded(width)
    }

    fn structure(&self) -> Result<LogicalType> {
        let fields = match self.args.first().map(|value| &value.kind) {
            None | Some(EdnKind::Nil) => &[][..],
            Some(EdnKind::Map(fields)) => fields.as_slice(),
            _ => return Err(invalid_type("Struct fields require a map")),
        };
        Ok(LogicalType::Struct(fields.iter().map(|(name, value)| Ok((field_name(name)?, data_type(value)?))).collect::<Result<_>>()?))
    }

    fn map(&self) -> Result<LogicalType> {
        let (element, options) = self.args.split_last().ok_or_else(|| invalid_type("Map type requires its entry type"))?;
        let sorted = options.first().and_then(|options| options.option("sorted?")).is_some_and(is_given);
        list_of(ListKind::Map { sorted }, element)
    }

    fn scalar(&self) -> Result<LogicalType> {
        let named = NAMED_SCALARS.into_iter().find_map(|(name, scalar)| (name == self.head).then_some(scalar));
        let scalar = named.map_or_else(|| self.sized(), Ok)?;
        scalar.validate()?;
        Ok(LogicalType::Scalar(scalar))
    }

    fn sized(&self) -> Result<S> {
        match self.head {
            "fixed-size-binary" => Ok(S::FixedSizeBinary(self.narrowed(0, "Fixed binary width exceeds signed 32 bits")?)),
            "decimal" => self.decimal_type(),
            "date" => date(self.arg(0)?),
            "interval" => interval(self.arg(0)?),
            _ => self.timed(),
        }
    }

    fn decimal_type(&self) -> Result<S> {
        Ok(S::Decimal {
            precision: self.narrowed(0, "Decimal precision exceeds signed 32 bits")?,
            scale: self.narrowed(1, "Decimal scale exceeds signed 32 bits")?,
            bit_width: self.narrowed(2, "Invalid decimal bit width")?,
        })
    }

    fn narrowed<T: TryFrom<i64>>(&self, index: usize, refusal: &'static str) -> Result<T> {
        integer(self.arg(index)?)?.try_into().map_err(|_| invalid_type(refusal))
    }

    fn timed(&self) -> Result<S> {
        match self.head {
            "timestamp-local" => Ok(S::Timestamp { unit: unit(self.arg(0)?)?, timezone: None }),
            "instant" => Ok(utc_timestamp()),
            "timestamp-tz" => {
                let timezone = timezone(self.arg(1)?)?;
                Ok(S::Timestamp { unit: unit(self.arg(0)?)?, timezone: Some(timezone) })
            }
            _ => self.clock_type(),
        }
    }

    fn clock_type(&self) -> Result<S> {
        match self.head {
            "duration" => Ok(S::Duration(unit(self.arg(0)?)?)),
            "time-local" => time_local(self.arg(0)?),
            head => Err(invalid_type(format!("Unsupported cast type {head}"))),
        }
    }
}

fn list_of(kind: ListKind, element: &Edn) -> Result<LogicalType> {
    Ok(LogicalType::List { kind, element: Box::new(data_type(element)?) })
}

fn timezone(form: &Edn) -> Result<String> {
    let EdnKind::String(timezone) = &form.kind else { return Err(invalid_type("Timezone requires a string")); };
    Ok(timezone.clone())
}

fn time_local(form: &Edn) -> Result<S> {
    let unit = unit(form)?;
    Ok(S::Time { unit, bit_width: xtql_step::time_local_bit_width(unit >= TimeUnit::Microsecond) as u8 })
}

fn date(form: &Edn) -> Result<S> {
    match form.keyword() {
        Some("day") => Ok(S::DateDay),
        Some("milli") => Ok(S::DateMilli),
        _ => Err(invalid_type("Unknown date unit")),
    }
}

fn interval(form: &Edn) -> Result<S> {
    match form.keyword() {
        Some("year-month") => Ok(S::Interval(IntervalUnit::YearMonth)),
        Some("day-time") => Ok(S::Interval(IntervalUnit::DayTime)),
        Some("month-day-nano") => Ok(S::Interval(IntervalUnit::MonthDayNano)),
        Some("month-day-micro") => Ok(S::IntervalMonthDayMicro),
        _ => Err(invalid_type("Unknown interval unit")),
    }
}

pub(crate) fn field_name(form: &Edn) -> Result<String> {
    field_text(form, false)
}

fn field_text(form: &Edn, readable: bool) -> Result<String> {
    match &form.kind {
        EdnKind::Vector(values) => items_text("[", values, "]"),
        EdnKind::List(values) => items_text("(", values, ")"),
        EdnKind::Set(values) => items_text("#{", values, "}"),
        EdnKind::Map(fields) => entries_text(fields),
        _ => atom_text(form, readable),
    }
}

fn items_text(open: &str, values: &[Edn], close: &str) -> Result<String> {
    Ok(format!("{open}{}{close}", values.iter().map(|value| field_text(value, true)).collect::<Result<Vec<_>>>()?.join(" ")))
}

fn entries_text(fields: &[(Edn, Edn)]) -> Result<String> {
    Ok(format!("{{{}}}", fields.iter().map(|(key, value)| Ok(format!("{} {}", field_text(key, true)?, field_text(value, true)?))).collect::<Result<Vec<_>>>()?.join(", ")))
}

fn atom_text(form: &Edn, readable: bool) -> Result<String> {
    match &form.kind {
        EdnKind::String(value) if readable => Ok(quoted(value)),
        EdnKind::String(value) | EdnKind::Symbol(value) => Ok(value.clone()),
        EdnKind::Keyword(value) => Ok(format!(":{value}")),
        _ => scalar_text(form, readable),
    }
}

fn scalar_text(form: &Edn, readable: bool) -> Result<String> {
    match &form.kind {
        EdnKind::Character(value) => Ok(character_text(*value, readable)),
        EdnKind::Bool(value) => Ok(value.to_string()),
        EdnKind::Nil => Ok(suffix(readable, "nil").into()),
        _ => numeral_text(form, readable),
    }
}

/// What only a readable form writes.
fn suffix(readable: bool, text: &str) -> &str {
    if readable { text } else { "" }
}

fn quoted(value: &str) -> String {
    let mut result = String::from("\"");
    for character in value.chars() {
        if let Some(letter) = cast_step::escape_letter(character) {
            result.push('\\');
            result.push(letter);
        } else {
            result.push(character);
        }
    }
    result.push('\"');
    result
}

fn character_text(value: char, readable: bool) -> String {
    if !readable { return value.to_string(); }
    match cast_step::named_char(value) {
        Some(name) => format!("\\{}", character_label(name)),
        None => format!("\\{value}"),
    }
}

fn character_label(name: cast_step::NamedChar) -> &'static str {
    use cast_step::NamedChar;
    match name {
        NamedChar::Newline => "newline",
        NamedChar::Space => "space",
        NamedChar::Tab => "tab",
        NamedChar::Return => "return",
        NamedChar::Control(control) => control_label(control),
    }
}

fn control_label(control: cast_step::ControlChar) -> &'static str {
    match control {
        cast_step::ControlChar::Backspace => "backspace",
        cast_step::ControlChar::Formfeed => "formfeed",
    }
}

fn numeral_text(form: &Edn, readable: bool) -> Result<String> {
    match &form.kind {
        EdnKind::Integer(value) => Ok(value.to_string()),
        EdnKind::Float(value) => Ok(float_text(*value, readable)),
        EdnKind::BigInteger(value) => Ok(format!("{value}{}", suffix(readable, "N"))),
        EdnKind::Decimal(value) => Ok(rtdb_storage_encoding::decimal_text::canonical_decimal_text(value)? + suffix(readable, "M")),
        _ => Err(invalid_type("Object-valued struct field names require their reader-specific string representation")),
    }
}

fn float_text(value: f64, readable: bool) -> String {
    if !readable || value.is_finite() { return rtdb_scalar::float_text::java_f64_text(value); }
    if value.is_nan() { return "##NaN".into(); }
    if value > 0.0 { "##Inf".into() } else { "##-Inf".into() }
}

#[cfg(test)]
mod tests {
    use rtdb_storage_encoding::ordered::StructFields;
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

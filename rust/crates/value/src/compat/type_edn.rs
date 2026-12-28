#[path = "type_edn_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod type_edn_step;
use type_edn_step as step;

use std::fmt;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use serde_json::Value;

use crate::{error::{Anomaly, Result}, logical::{IntervalUnit, ListKind, LogicalType, RunEndWidth, ScalarType, TimeUnit}};

/// The structured form of an XTDB type literal.
/// Field and time zone names borrow the logical type being described.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TypeForm<'a> {
    Keyword(&'a str),
    Text(&'a str),
    Integer(i64),
    Boolean(bool),
    Vector(Vec<Self>),
    Set(Vec<Self>),
    Map(Vec<(Self, Self)>),
}

impl fmt::Display for TypeForm<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Keyword(value) => write!(f, ":{value}"),
            Self::Text(value) => quoted(value, f),
            Self::Integer(value) => write!(f, "{value}"),
            Self::Boolean(value) => write!(f, "{value}"),
            Self::Map(entries) => write_map(entries, f),
            Self::Vector(elements) => write_sequence(elements, false, f),
            Self::Set(elements) => write_sequence(elements, true, f),
        }
    }
}

fn write_map(entries: &[(TypeForm<'_>, TypeForm<'_>)], f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("{")?;
    for (index, (key, value)) in entries.iter().enumerate() {
        if step::separator(index) { f.write_str(", ")?; }
        write!(f, "{key} {value}")?;
    }
    f.write_str("}")
}

fn write_sequence(elements: &[TypeForm<'_>], set: bool, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let (open, close) = step::delimiters(set);
    if set { f.write_str("#")?; }
    write!(f, "{open}")?;
    for (index, element) in elements.iter().enumerate() {
        if step::separator(index) { f.write_str(" ")?; }
        write!(f, "{element}")?;
    }
    write!(f, "{close}")
}

fn quoted(value: &str, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("\"")?;
    let mut start = 0;
    for (index, ch) in value.char_indices() {
        let span = || value.get(start..index).ok_or(fmt::Error);
        match step::escape(ch) {
            step::Escape::Short(letter) => write!(f, "{}\\{letter}", span()?)?,
            step::Escape::Hex => write!(f, "{}\\u{:04x}", span()?, u32::from(ch))?,
            step::Escape::Plain => continue,
        }
        start = step::after_escape(index, ch.len_utf8());
    }
    f.write_str(value.get(start..).ok_or(fmt::Error)?)?;
    f.write_str("\"")
}

impl LogicalType {
    /// EDN spelling used by `information_schema.columns.xt_type` and live column metadata.
    pub fn to_edn(&self) -> Result<String> { Ok(self.type_form()?.to_string()) }

    /// Checks whether this type has an XTDB EDN spelling without allocating the form.
    pub fn validate_type_form(&self) -> Result<()> {
        match self {
            Self::List { kind: ListKind::TimestampTzRange, .. } => Ok(()),
            Self::List { element, .. } | Self::Maybe(element) | Self::RunEndEncoded { value: element, .. } => {
                element.validate_type_form()
            }
            Self::Struct(fields) => fields.values().try_for_each(Self::validate_type_form),
            Self::Union(legs) => legs.iter().try_for_each(Self::validate_type_form),
            Self::Scalar(scalar @ (ScalarType::U8 | ScalarType::U16 | ScalarType::U32 | ScalarType::U64 | ScalarType::F16)) => {
                scalar_type_form(scalar).map(|_| ())
            }
            Self::Scalar(_) | Self::Nothing | Self::Null => Ok(()),
        }
    }

    pub fn type_form(&self) -> Result<TypeForm<'_>> {
        use LogicalType as L;
        use TypeForm::{Keyword, Map, Set, Text, Vector};
        Ok(match self {
            L::Nothing => Keyword("nothing"),
            L::Null => Keyword("null"),
            L::Maybe(ty) => nullable_form(ty.type_form()?),
            L::RunEndEncoded { width, value } => Vector(vec![Keyword(run_keyword(*width)), value.type_form()?]),
            L::Union(legs) => Set(legs.iter().map(Self::type_form).collect::<Result<_>>()?),
            L::Struct(fields) => Vector(vec![Keyword("struct"), Map(fields.iter().map(|(name, ty)| Ok((Text(name), ty.type_form()?))).collect::<Result<_>>()?)]),
            L::List { kind, element } => list_form(kind, element)?,
            L::Scalar(scalar) => scalar_type_form(scalar)?,
        })
    }
}

fn nullable_form(base: TypeForm<'_>) -> TypeForm<'_> {
    let mut elements = vec![TypeForm::Keyword("?")];
    match base {
        TypeForm::Vector(parts) => elements.extend(parts),
        other => elements.push(other),
    }
    TypeForm::Vector(elements)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    width is I16 ==> out@ == "ree-i16"@,
    width is I32 ==> out@ == "ree"@,
    width is I64 ==> out@ == "ree-i64"@,
))]
fn run_keyword(width: RunEndWidth) -> &'static str {
    match width {
        RunEndWidth::I16 => "ree-i16", RunEndWidth::I32 => "ree", RunEndWidth::I64 => "ree-i64",
    }
}

fn list_form<'a>(kind: &ListKind, element: &'a LogicalType) -> Result<TypeForm<'a>> {
    use TypeForm::{Boolean, Integer, Keyword, Map, Vector};
    Ok(match kind {
        ListKind::TimestampTzRange => Keyword("tstz-range"),
        ListKind::List => Vector(vec![Keyword("list"), element.type_form()?]),
        ListKind::Set => Vector(vec![Keyword("set"), element.type_form()?]),
        ListKind::FixedSizeList(size) => Vector(vec![Keyword("fixed-size-list"), Integer(i64::from(*size)), element.type_form()?]),
        ListKind::Map { sorted } => Vector(vec![Keyword("map"), Map(vec![(Keyword("sorted?"), Boolean(*sorted))]), element.type_form()?]),
    })
}

impl LogicalType {
    /// The leading keyword of the type's EDN spelling — `i64`, `utf8`, `timestamp-tz`, `list` — as `xtdb.types/col-type-head` names it.
    pub fn type_head(&self) -> String {
        match self.type_form() {
            Ok(TypeForm::Keyword(head)) => head.to_string(),
            Ok(TypeForm::Vector(elements)) => match elements.first() { Some(TypeForm::Keyword(head)) => head.to_string(), _ => format!("{self:?}").to_lowercase() },
            Ok(TypeForm::Set(_)) => "union".into(),
            _ => match self { Self::Scalar(scalar) => format!("{scalar:?}").to_lowercase(), _ => format!("{self:?}").to_lowercase() },
        }
    }
}

/// The reference's `codegen-call` default: `upper not applicable to types i64`, `+ not applicable to types i64 and utf8`.
pub fn function_type_mismatch<'a>(name: &str, types: impl IntoIterator<Item = &'a LogicalType>) -> Anomaly {
    let heads: Vec<String> = types.into_iter().map(LogicalType::type_head).collect();
    let listed = match heads.split_last() {
        None => String::new(),
        Some((last, init)) if step::needs_conjunction(init.len()) => format!("{} and {last}", init.join(", ")),
        Some((last, _)) => last.clone(),
    };
    Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, format!("{name} not applicable to types {listed}"))
}

fn scalar_type_form(scalar: &ScalarType) -> Result<TypeForm<'_>> {
    use ScalarType as S;
    use TypeForm::Keyword;
    match scalar {
        S::Bool => Ok(Keyword("bool")),
        S::I8 => Ok(Keyword("i8")),
        S::I16 => Ok(Keyword("i16")),
        S::I32 => Ok(Keyword("i32")),
        S::I64 => Ok(Keyword("i64")),
        S::F32 => Ok(Keyword("f32")),
        S::F64 => Ok(Keyword("f64")),
        other => data_type_form(other),
    }
}

fn data_type_form(scalar: &ScalarType) -> Result<TypeForm<'_>> {
    use ScalarType as S;
    use TypeForm::{Integer, Keyword, Vector};
    match scalar {
        S::Utf8 => Ok(Keyword("utf8")),
        S::Binary => Ok(Keyword("varbinary")),
        S::FixedSizeBinary(size) => Ok(Vector(vec![Keyword("fixed-size-binary"), Integer(i64::from(*size))])),
        S::Decimal { precision, scale, bit_width } => {
            let (p, s, w) = step::decimal_fields(*precision, *scale, *bit_width);
            Ok(Vector(vec![Keyword("decimal"), Integer(p), Integer(s), Integer(w)]))
        }
        other => temporal_form(other),
    }
}

fn temporal_form(scalar: &ScalarType) -> Result<TypeForm<'_>> {
    use ScalarType as S;
    use TypeForm::{Keyword, Vector};
    Ok(match scalar {
        S::DateDay => Vector(vec![Keyword("date"), Keyword("day")]),
        S::DateMilli => Vector(vec![Keyword("date"), Keyword("milli")]),
        S::Time { unit, .. } => Vector(vec![Keyword("time-local"), Keyword(unit_keyword(*unit))]),
        S::Timestamp { unit, timezone } => timestamp_form(*unit, timezone.as_deref()),
        S::Duration(unit) => Vector(vec![Keyword("duration"), Keyword(unit_keyword(*unit))]),
        S::Interval(unit) => Vector(vec![Keyword("interval"), Keyword(interval_keyword(*unit))]),
        S::IntervalMonthDayMicro => Vector(vec![Keyword("interval"), Keyword("month-day-micro")]),
        other => return identifier_form(other),
    })
}

fn timestamp_form(unit: TimeUnit, zone: Option<&str>) -> TypeForm<'_> {
    use TypeForm::{Keyword, Text, Vector};
    match zone {
        Some(tz) if step::instant(unit == TimeUnit::Microsecond, tz == "UTC") => Keyword("instant"),
        Some(tz) => Vector(vec![Keyword("timestamp-tz"), Keyword(unit_keyword(unit)), Text(tz)]),
        None => Vector(vec![Keyword("timestamp-local"), Keyword(unit_keyword(unit))]),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    unit is YearMonth ==> out@ == "year-month"@,
    unit is DayTime ==> out@ == "day-time"@,
    unit is MonthDayNano ==> out@ == "month-day-nano"@,
))]
fn interval_keyword(unit: IntervalUnit) -> &'static str {
    match unit {
        IntervalUnit::YearMonth => "year-month", IntervalUnit::DayTime => "day-time", IntervalUnit::MonthDayNano => "month-day-nano",
    }
}

fn identifier_form(scalar: &ScalarType) -> Result<TypeForm<'_>> {
    use ScalarType as S;
    use TypeForm::Keyword;
    match scalar {
        S::Keyword => Ok(Keyword("keyword")), S::Uuid => Ok(Keyword("uuid")), S::Uri => Ok(Keyword("uri")),
        S::Oid => Ok(Keyword("oid")), S::RegClass => Ok(Keyword("regclass")), S::RegProc => Ok(Keyword("regproc")),
        _ => Err(Anomaly::from_code(crate::errors::TYPE_RENDERING, "EDN type metadata does not support this numeric type")),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    unit is Second ==> out@ == "second"@,
    unit is Millisecond ==> out@ == "milli"@,
    unit is Microsecond ==> out@ == "micro"@,
    unit is Nanosecond ==> out@ == "nano"@,
))]
fn unit_keyword(unit: TimeUnit) -> &'static str {
    match unit {
        TimeUnit::Second => "second", TimeUnit::Millisecond => "milli", TimeUnit::Microsecond => "micro", TimeUnit::Nanosecond => "nano",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn type_forms_keep_keywords_sets_and_borrowed_field_names() {
        use TypeForm::{Keyword, Map, Set, Text, Vector};
        let item = LogicalType::Scalar(ScalarType::I64).join(&LogicalType::Scalar(ScalarType::Utf8));
        let ty = LogicalType::Struct([("quoted \"field\"".into(), LogicalType::list(item).maybe())].into()).maybe();
        assert_eq!(ty.type_form().unwrap(), Vector(vec![Keyword("?"), Keyword("struct"), Map(vec![(
            Text("quoted \"field\""), Vector(vec![Keyword("?"), Keyword("list"), Set(vec![Keyword("i64"), Keyword("utf8")])]),
        )])]));
        assert_eq!(ty.to_edn().unwrap(), "[:? :struct {\"quoted \\\"field\\\"\" [:? :list #{:i64 :utf8}]}]");
    }

    #[test]
    fn type_form_validation_preserves_opaque_and_rendered_components() {
        let unsupported = LogicalType::Scalar(ScalarType::U8);
        let list = LogicalType::list(unsupported.clone()).maybe();
        let error = list.validate_type_form().unwrap_err();
        assert_eq!(error.code, list.type_form().unwrap_err().code);
        assert_eq!(error.message.as_deref(), Some("EDN type metadata does not support this numeric type"));
        let range = LogicalType::List { kind: ListKind::TimestampTzRange, element: Box::new(unsupported) };
        range.validate_type_form().unwrap();
        assert_eq!(range.to_edn().unwrap(), ":tstz-range");
    }

    #[test]
    fn type_form_text_preserves_the_previous_escape_rules() {
        let text = "\u{1}😀\u{8}\u{c}\n\r\t\"\\ë";
        assert_eq!(TypeForm::Text(text).to_string(), serde_json::to_string(text).unwrap());
    }
}

/// Retains the type form of a column-type diagnostic value.
pub fn column_type_data(form: &TypeForm<'_>) -> Result<Value> { Ok(type_json(form)) }

/// Retains both the form and the vector type tag for diagnostics.
pub fn vector_type_data(form: &TypeForm<'_>) -> Result<Value> {
    Ok(serde_json::json!({"$transit/type": "tagged", "tag": "rtdb/type", "value": type_json(form)}))
}

fn type_json(form: &TypeForm<'_>) -> Value {
    match form {
        TypeForm::Keyword(value) => serde_json::json!({"$transit/type": "keyword", "value": value}),
        TypeForm::Text(value) => Value::String((*value).into()),
        TypeForm::Integer(value) => Value::from(*value),
        TypeForm::Boolean(value) => Value::Bool(*value),
        TypeForm::Vector(values) => Value::Array(values.iter().map(type_json).collect()),
        TypeForm::Set(values) => serde_json::json!({"$transit/type": "tagged", "tag": "set", "value": Value::Array(values.iter().map(type_json).collect())}),
        TypeForm::Map(entries) => serde_json::json!({"$transit/type": "map", "value": Value::Array(entries.iter().map(|(key, value)| Value::Array(vec![type_json(key), type_json(value)])).collect())}),
    }
}

#[path = "diagnostics_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod diagnostics_step;
use diagnostics_step as step;
#[path = "diagnostics_w29_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod diagnostics_w29_step;
use diagnostics_w29_step::{self as shape, Shown, TypeToken};

use std::{collections::BTreeMap, fmt};

use rtdb_value::error::{Anomaly, AnomalyCategory};
use crate::compat::type_edn::TypeForm;
use serde::{Serialize, Serializer, ser::{SerializeMap, SerializeSeq}};
use serde_json::Value;

/// The plain JSON projection shared by PgWire and Flight SQL anomalies.
#[derive(Serialize)]
pub struct JsonAnomaly<'a> {
    category: AnomalyCategory,
    #[serde(skip_serializing_if = "Option::is_none")]
    code: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    message: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    data: Option<JsonContext<'a>>,
}

impl<'a> From<&'a Anomaly> for JsonAnomaly<'a> {
    fn from(error: &'a Anomaly) -> Self {
        Self { category: error.category(), code: error_code(error), message: error.message.as_deref(),
            data: step::include_context(error.context.len()).then_some(JsonContext { entries: &error.context }) }
    }
}

fn error_code(error: &Anomaly) -> Option<&str> {
    let code = error.diagnostic_code();
    step::include_code(code.len()).then_some(code)
}

struct JsonContext<'a> { entries: &'a BTreeMap<String, Value> }

impl Serialize for JsonContext<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(None)?;
        for (key, value) in self.entries {
            map.serialize_entry(key, &JsonValue { value, depth: 0 })?;
        }
        map.end()
    }
}

struct JsonValue<'a> { value: &'a Value, depth: usize }

impl Serialize for JsonValue<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let depth = step::child_depth(self.depth)
            .ok_or_else(|| <S::Error as serde::ser::Error>::custom("Diagnostic context nesting exceeds its limit"))?;
        match shape::shown(projected(self.value)) {
            Shown::Text(value) => value.serialize(serializer),
            Shown::Inner(value) => JsonValue { value, depth }.serialize(serializer),
            Shown::Type(value) => serializer.collect_str(&VectorTypeDisplay(value)),
            Shown::Entries(entries) => serialize_entries(entries, depth, serializer),
            Shown::Itself => serialize_plain(self.value, depth, serializer),
        }
    }
}

fn projected(value: &Value) -> Option<Wrapped<'_>> {
    let wrapper = wrapped(value)?;
    let valid = match &wrapper {
        Wrapped::Keyword(_) | Wrapped::Symbol(_) => true,
        Wrapped::Set(set) => set.is_array(),
        Wrapped::VectorType(form) => write_type(form, &mut Discard, 0).is_ok(),
        Wrapped::Map(entries) => {
            let keys = entries.iter().take_while(|entry| text_entry(entry).is_some()).count();
            step::project_map(entries.len(), keys)
        }
    };
    valid.then_some(wrapper)
}

fn text_entry(entry: &Value) -> Option<(&str, &Value)> {
    let (key, value) = map_entry(entry)?;
    Some((map_key(key)?, value))
}

fn serialize_entries<S: Serializer>(entries: &[Value], depth: usize, serializer: S) -> Result<S::Ok, S::Error> {
    let mut map = serializer.serialize_map(Some(entries.len()))?;
    for entry in entries {
        let (key, value) = text_entry(entry)
            .ok_or_else(|| <S::Error as serde::ser::Error>::custom("A Transit map entry has no text key"))?;
        map.serialize_entry(key, &JsonValue { value, depth })?;
    }
    map.end()
}

fn serialize_plain<S: Serializer>(value: &Value, depth: usize, serializer: S) -> Result<S::Ok, S::Error> {
    match value {
        Value::Object(fields) if step::plain_object(fields.contains_key("$transit/type")) => {
            let mut map = serializer.serialize_map(Some(fields.len()))?;
            for (key, value) in fields { map.serialize_entry(key, &JsonValue { value, depth })?; }
            map.end()
        }
        Value::Array(values) => {
            let mut sequence = serializer.serialize_seq(Some(values.len()))?;
            for value in values { sequence.serialize_element(&JsonValue { value, depth })?; }
            sequence.end()
        }
        value => value.serialize(serializer),
    }
}

type Wrapped<'a> = shape::Wrapped<&'a str, &'a Value, &'a [Value]>;

fn wrapped(value: &Value) -> Option<Wrapped<'_>> {
    let fields = value.as_object()?;
    let representation = fields.get("value")?;
    let kind = fields.get("$transit/type")?.as_str()?;
    if !step::wrapper_size(fields.len(), kind == "tagged") { return None; }
    let tag = if kind == "tagged" { tag_wrapper(fields.get("tag")?.as_str()?) } else { None };
    let wrapper = shape::wrapper_of(kind == "keyword", kind == "symbol", kind == "map", tag)?;
    shape::wrapped_as(wrapper, representation.as_str(), representation.as_array().map(Vec::as_slice), representation)
}

fn tag_wrapper(tag: &str) -> Option<shape::Wrapper> { shape::tagged_as(tag == "set", tag == "rtdb/type") }

fn map_entry(value: &Value) -> Option<(&Value, &Value)> {
    let pair = value.as_array()?;
    if !step::entry_size(pair.len()) { return None; }
    Some((pair.first()?, pair.last()?))
}

fn map_key(value: &Value) -> Option<&str> { shape::key_text(wrapped(value), value.as_str()) }

struct Discard;
impl fmt::Write for Discard { fn write_str(&mut self, _: &str) -> fmt::Result { Ok(()) } }

struct VectorTypeDisplay<'a>(&'a Value);
impl fmt::Display for VectorTypeDisplay<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("#xt/type ")?;
        write_type(self.0, f, 0)
    }
}

fn write_type(value: &Value, output: &mut impl fmt::Write, depth: usize) -> fmt::Result {
    let child = step::child_depth(depth).ok_or(fmt::Error)?;
    match wrapped(value) {
        Some(Wrapped::Keyword(keyword)) => write!(output, "{}", TypeForm::Keyword(keyword)),
        Some(Wrapped::Set(set)) => write_type_sequence(set.as_array().ok_or(fmt::Error)?, "#{", "}", output, child),
        Some(Wrapped::Map(entries)) => write_type_map(entries, output, child),
        _ => write_plain_type(value, output, child),
    }
}

fn write_plain_type(value: &Value, output: &mut impl fmt::Write, child: usize) -> fmt::Result {
    match shape::type_token(value.as_str(), value.as_i64(), value.as_bool(), value.as_array()).ok_or(fmt::Error)? {
        TypeToken::Text(text) => write!(output, "{}", TypeForm::Text(text)),
        TypeToken::Integer(number) => write!(output, "{number}"),
        TypeToken::Boolean(boolean) => write!(output, "{boolean}"),
        TypeToken::Items(values) => write_type_sequence(values, "[", "]", output, child),
    }
}

fn write_type_map(entries: &[Value], output: &mut impl fmt::Write, child: usize) -> fmt::Result {
    output.write_str("{")?;
    for (index, entry) in entries.iter().enumerate() {
        if step::needs_separator(index) { output.write_str(", ")?; }
        let (key, value) = map_entry(entry).ok_or(fmt::Error)?;
        write_type(key, output, child)?;
        output.write_str(" ")?;
        write_type(value, output, child)?;
    }
    output.write_str("}")
}

fn write_type_sequence(values: &[Value], open: &str, close: &str, output: &mut impl fmt::Write, depth: usize) -> fmt::Result {
    output.write_str(open)?;
    for (index, value) in values.iter().enumerate() {
        if step::needs_separator(index) { output.write_str(" ")?; }
        write_type(value, output, depth)?;
    }
    output.write_str(close)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::compat::type_edn::{TypeForm, vector_type_data};

    #[test]
    fn vector_type_context_projects_without_losing_its_transit_identity() {
        let form = TypeForm::Set(vec![TypeForm::Keyword("utf8"), TypeForm::Keyword("i64")]);
        let code = "rtdb.query-operators/incomparable-min-max-types";
        let error = Anomaly::from_code(rtdb_value::error::Code::new(code, rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid)), format!("Incomparable types in min/max aggregate: #xt/type {form}"))
            .with_context("from-type", vector_type_data(&form).unwrap());

        let bytes = serde_json::to_vec(&error).unwrap();
        assert_eq!(serde_json::from_slice::<Anomaly>(&bytes).unwrap(), Anomaly { code: error.code.public_code(), ..error.clone() });
        let plain = serde_json::to_value(JsonAnomaly::from(&error)).unwrap();
        assert_eq!(plain["data"]["from-type"], "#xt/type #{:utf8 :i64}");
        assert_eq!(plain["code"], code);
    }

    #[test]
    fn invalid_and_unknown_legacy_wrappers_keep_their_diagnostic_data() {
        let legacy = serde_json::json!([
            {"$transit/type":"keyword","value":42},
            {"$transit/type":"tagged","tag":"rtdb/type","value":null},
            {"$transit/type":"tagged","tag":"further/type","value":true}
        ]);
        let error = Anomaly::from_code(rtdb_value::error::Code::new("test/legacy", rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid)), "legacy context").with_context("legacy", legacy.clone());
        assert_eq!(serde_json::to_value(JsonAnomaly::from(&error)).unwrap()["data"]["legacy"], legacy);
    }

    #[test]
    fn a_bounded_json_writer_can_stop_during_a_typed_vector_form() {
        struct Limited { remaining: usize, reached: usize }
        impl std::io::Write for Limited {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                if bytes.len() > self.remaining { return Err(std::io::Error::other("diagnostic byte limit")); }
                self.remaining -= bytes.len();
                self.reached += bytes.len();
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> { Ok(()) }
        }
        let names = (0..2048).map(|index| format!("f{index}")).collect::<Vec<_>>();
        let fields = names.iter().map(|name| (TypeForm::Text(name), TypeForm::Keyword("i64"))).collect();
        let form = TypeForm::Vector(vec![TypeForm::Keyword("struct"), TypeForm::Map(fields)]);
        let error = Anomaly::from_code(rtdb_value::error::Code::new("test/limits", rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid)), "typed context").with_context("from-type", vector_type_data(&form).unwrap());
        let mut writer = Limited { remaining: 4096, reached: 0 };
        let error = serde_json::to_writer(&mut writer, &JsonAnomaly::from(&error)).unwrap_err();
        assert!(error.to_string().contains("diagnostic byte limit"));
        assert!(writer.reached > 4000);
    }
}

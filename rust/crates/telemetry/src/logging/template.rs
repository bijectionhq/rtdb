//! JSON log event templates selected with `RTDB_LOG_JSON_TEMPLATE`.
//!
//! A template is read and compiled once at startup from a bundled `rtdb:` URI or from a `file:`
//! URI. A resolver or option RTDB cannot honour refuses startup rather than writing a different
//! line. `tracing` events carry no exception or marker, so those resolvers resolve to nothing.

use chrono::{DateTime, Datelike, FixedOffset, Offset, TimeZone, Timelike, Utc};
use rtdb_value::error::{Anomaly, Result};
use serde_json::{Map, Value};
use std::borrow::Cow;
use tracing::Level;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod template_step;
use template_step::{self as step, Basic, EventField, Plain, Reader, LevelField, TimestampOptions, DateOutput, DateNumber, Clock, EpochForm, EpochUnit, OffsetShape, Conversion, Token, Quoted, RegexChar, Source, ZoneForm};

const BUNDLED: [(&str, &str); 1] = [
    (DEFAULT_TEMPLATE_URI, include_str!("templates/AwsCloudWatchLayout.json")),
];

/// Default bundled JSON event template.
pub(crate) const DEFAULT_TEMPLATE_URI: &str = "rtdb:logging/AwsCloudWatchLayout.json";

const MAX_TEMPLATE_BYTES: u64 = 1 << 20;

fn refused(message: impl rtdb_value::error::Wording) -> Anomaly { Anomaly::from_code(crate::errors::JSON_TEMPLATE, message) }

/// One event, as the resolvers see it.
pub(super) struct Event<'a> {
    pub timestamp: DateTime<Utc>,
    pub level: Level,
    pub logger: &'a str,
    pub message: &'a str,
    pub thread: &'a str,
    pub context: &'a [(&'static str, String)],
    pub file: Option<&'a str>,
    pub line: Option<u32>,
    pub module: Option<&'a str>,
    pub counter: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct JsonTemplate { uri: String, root: Node }

#[derive(Clone, Debug, PartialEq, Eq)]
enum Node {
    Constant(Value),
    Object(Vec<(String, Node)>),
    Array(Vec<Node>),
    Resolver(Resolver),
}

type Resolver = step::Compiled<Timestamp, String, Vec<Part>>;

#[derive(Clone, Debug, PartialEq, Eq)]
enum Timestamp {
    Pattern { format: Vec<DatePart>, zone: Zone },
    Epoch { unit: EpochUnit, rounded: bool },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Zone { Local, Fixed(i32) }

#[derive(Clone, Debug, PartialEq, Eq)]
enum DatePart { Literal(String), Field(char, usize) }

#[derive(Clone, Debug, PartialEq, Eq)]
enum Part {
    Literal(String),
    Level(Vec<(String, String)>),
    Plain(Conversion),
    /// `%replace{pattern}{^literal$}{replacement}`: only a whole-value literal match.
    Replace { inner: Vec<Part>, whole: String, replacement: String },
}

impl JsonTemplate {
    /// Reads the template named by `uri`.
    /// - Errors: a URI that is neither a bundled `rtdb:` template nor a readable `file:`, malformed JSON, or a resolver RTDB cannot honour.
    pub(crate) fn load(uri: &str) -> Result<Self> {
        let bundled = BUNDLED.iter().find_map(|(name, text)| step::bundle_entry(uri, name, *text));
        let source = step::template_source(bundled.is_some(), uri.starts_with("rtdb:"), uri.starts_with("file:"));
        match (source, bundled) {
            (Source::Bundled, Some(text)) => Self::parse(uri, text),
            (Source::File, _) => Self::parse(uri, &read_file(&named_file(uri)?)?),
            (Source::Unknown, _) => Err(unknown_template(uri)),
            (Source::Refused | Source::Bundled, _) => Err(refused(format!("RTDB_LOG_JSON_TEMPLATE names {uri:?}, which is neither a bundled rtdb: template nor a file: URI"))),
        }
    }

    fn parse(uri: &str, text: &str) -> Result<Self> {
        let value: Value = serde_json::from_str(text).map_err(|error| refused(format!("The JSON template {uri} is not JSON: {error}")))?;
        if !value.is_object() { return Err(refused(format!("The JSON template {uri} is not a JSON object"))); }
        Ok(Self { uri: uri.to_owned(), root: compile(&value).map_err(|error| refused(format!("The JSON template {uri}: {}", error.message.unwrap_or_default())))? })
    }

    pub(crate) fn uri(&self) -> &str { &self.uri }

    pub(super) fn uses_counter(&self) -> bool { self.root.uses_counter() }

    pub(super) fn render(&self, event: &Event<'_>) -> Value {
        self.root.resolve(event).unwrap_or_else(|| Value::Object(Map::new()))
    }
}

fn unknown_template(uri: &str) -> Anomaly {
    let known = BUNDLED.iter().map(|(uri, _)| *uri).collect::<Vec<_>>().join(", ");
    refused(format!("RTDB_LOG_JSON_TEMPLATE names {uri:?}; the bundled templates are {known}, and any other template is read from a file: URI"))
}

fn named_file(uri: &str) -> Result<std::path::PathBuf> {
    uri.strip_prefix("file:").and_then(file_path)
        .ok_or_else(|| refused(format!("RTDB_LOG_JSON_TEMPLATE names {uri:?}, which is not an absolute file: URI")))
}

fn read_file(path: &std::path::Path) -> Result<String> {
    use std::io::Read;
    let mut text = String::new();
    std::fs::File::open(path)
        .and_then(|file| file.take(MAX_TEMPLATE_BYTES + 1).read_to_string(&mut text))
        .map_err(|error| refused(format!("The JSON template {} cannot be read: {error}", path.display())))?;
    if !step::template_fits(text.len() as u64, MAX_TEMPLATE_BYTES) { return Err(refused(format!("The JSON template {} is over 1 MiB", path.display()))); }
    Ok(text)
}

/// `file:///path`, `file://localhost/path` or `file:/path`, percent-decoded.
fn file_path(rest: &str) -> Option<std::path::PathBuf> {
    let path = match rest.strip_prefix("//") {
        Some(rest) => rest.strip_prefix("localhost").unwrap_or(rest),
        None => rest,
    };
    if !path.starts_with('/') { return None; }
    percent_decoded(path).map(std::path::PathBuf::from)
}

fn percent_decoded(text: &str) -> Option<String> {
    let mut decoded = Vec::with_capacity(text.len());
    let mut bytes = text.bytes();
    while let Some(byte) = bytes.next() {
        decoded.push(if byte == b'%' { hex_pair([bytes.next()?, bytes.next()?])? } else { byte });
    }
    String::from_utf8(decoded).ok()
}

fn hex_pair(digits: [u8; 2]) -> Option<u8> {
    u8::from_str_radix(std::str::from_utf8(&digits).ok()?, 16).ok()
}

fn invalid(message: impl rtdb_value::error::Wording) -> Anomaly { refused(message) }

fn compile(value: &Value) -> Result<Node> {
    Ok(match value {
        Value::Object(fields) if fields.contains_key("$resolver") => Node::Resolver(resolver(fields)?),
        Value::Object(fields) => Node::Object(fields.iter().map(|(key, value)| Ok((key.clone(), compile(value)?))).collect::<Result<_>>()?),
        Value::Array(values) => Node::Array(values.iter().map(compile).collect::<Result<_>>()?),
        constant => Node::Constant(constant.clone()),
    })
}

fn string<'a>(fields: &'a Map<String, Value>, key: &str) -> Result<Option<&'a str>> {
    match fields.get(key) {
        None => Ok(None),
        Some(Value::String(value)) => Ok(Some(value)),
        Some(_) => Err(invalid(format!("{key} must be a string"))),
    }
}

fn boolean(fields: &Map<String, Value>, key: &str) -> Result<bool> {
    match fields.get(key) {
        None => Ok(false),
        Some(Value::Bool(value)) => Ok(*value),
        Some(_) => Err(invalid(format!("{key} must be true or false"))),
    }
}

fn unsupported(name: &str, what: &str) -> Anomaly { invalid(format!("the {name} resolver's {what} is not supported")) }

fn resolver(fields: &Map<String, Value>) -> Result<Resolver> {
    let name = step::with_default(string(fields, "$resolver")?, "");
    let field = string(fields, "field")?;
    match step::reader_for(name) {
        Reader::Timestamp => timestamp(fields).map(Resolver::Timestamp),
        Reader::Level => level_field(fields, field).map(|field| Resolver::Basic(Basic::Level(field))),
        Reader::Mdc => mdc(fields),
        Reader::Pattern => pattern_resolver(fields),
        Reader::Plain(plain) => plain_resolver(plain, name, field, fields),
    }
}

fn plain_resolver(plain: Plain, name: &str, field: Option<&str>, fields: &Map<String, Value>) -> Result<Resolver> {
    match plain {
        Plain::Named(read) => named(name, field, read),
        Plain::Source => source_resolver(field),
        Plain::Counter => counter(fields),
        Plain::Basic(basic) => basic_resolver(basic, fields),
        Plain::Unknown => Err(invalid(format!("the {name:?} resolver is not supported"))),
    }
}

fn basic_resolver(basic: Basic, fields: &Map<String, Value>) -> Result<Resolver> {
    if matches!(basic, Basic::Event(EventField::Message)) && fields.contains_key("pattern") {
        return Err(unsupported("message", "pattern"));
    }
    Ok(Resolver::Basic(basic))
}

/// The resolver `name`, which gives nothing but the name of `read`.
fn named(name: &str, field: Option<&str>, read: EventField) -> Result<Resolver> {
    if field == Some("name") { Ok(Resolver::Basic(Basic::Event(read))) } else { Err(unsupported(name, "field")) }
}

fn level_field(fields: &Map<String, Value>, field: Option<&str>) -> Result<LevelField> {
    match field {
        Some("name") => Ok(LevelField::Name),
        Some("severity") => severity_field(fields.get("severity").and_then(Value::as_object)),
        _ => Err(unsupported("level", "field")),
    }
}

fn severity_field(severity: Option<&Map<String, Value>>) -> Result<LevelField> {
    match severity.map(|severity| string(severity, "field")).transpose()?.flatten() {
        Some("keyword") => Ok(LevelField::SeverityKeyword),
        Some("code") => Ok(LevelField::SeverityCode),
        _ => Err(unsupported("level", "severity field")),
    }
}

fn mdc(fields: &Map<String, Value>) -> Result<Resolver> {
    if !step::accepts_mdc(fields.contains_key("pattern"), fields.contains_key("replacement")) { return Err(unsupported("mdc", "pattern")); }
    let flatten = match fields.get("flatten") {
        None | Some(Value::Bool(false)) => None,
        Some(Value::Bool(true)) => Some(String::new()),
        Some(Value::Object(flatten)) => Some(step::with_default(string(flatten, "prefix")?, "").to_owned()),
        Some(_) => return Err(unsupported("mdc", "flatten")),
    };
    Ok(Resolver::Mdc { key: string(fields, "key")?.map(str::to_owned), flatten })
}

fn source_resolver(field: Option<&str>) -> Result<Resolver> {
    Ok(match field {
        Some("fileName") => Resolver::Basic(Basic::Event(EventField::File)),
        Some("lineNumber") => Resolver::Basic(Basic::Event(EventField::Line)),
        Some("className") => Resolver::Basic(Basic::Event(EventField::Class)),
        Some("methodName") => Resolver::Basic(Basic::Absent),
        _ => return Err(unsupported("source", "field")),
    })
}

fn counter(fields: &Map<String, Value>) -> Result<Resolver> {
    let start = fields.get("start").map_or(Some(0), Value::as_i64).ok_or_else(|| unsupported("counter", "start"))?;
    Ok(Resolver::Counter { start, stringified: boolean(fields, "stringified")? })
}

fn pattern_resolver(fields: &Map<String, Value>) -> Result<Resolver> {
    let text = string(fields, "pattern")?.ok_or_else(|| invalid("the pattern resolver needs a pattern"))?;
    pattern(text).map(Resolver::Pattern)
}

fn timestamp(fields: &Map<String, Value>) -> Result<Timestamp> {
    let none = Map::new();
    let pattern = match step::timestamp_options(fields.get("epoch"), fields.get("pattern")) {
        TimestampOptions::Epoch(epoch) => return epoch_timestamp(epoch),
        TimestampOptions::Pattern(None) => &none,
        TimestampOptions::Pattern(Some(Value::Object(pattern))) => pattern,
        TimestampOptions::Pattern(Some(_)) => return Err(invalid("the timestamp pattern must be an object")),
    };
    pattern_timestamp(pattern)
}

fn pattern_timestamp(pattern: &Map<String, Value>) -> Result<Timestamp> {
    let format = date_format(step::with_default(string(pattern, "format")?, "yyyy-MM-dd'T'HH:mm:ss.SSSZZZ"))?;
    let zone = string(pattern, "timeZone")?.map_or(Ok(Zone::Local), fixed_zone)?;
    Ok(Timestamp::Pattern { format, zone })
}

fn epoch_timestamp(epoch: &Value) -> Result<Timestamp> {
    let epoch = epoch.as_object().ok_or_else(|| invalid("the timestamp epoch must be an object"))?;
    let unit = match string(epoch, "unit")? {
        None => EpochUnit::Secs,
        Some(name) => step::epoch_unit(name).ok_or_else(|| invalid(format!("the timestamp epoch unit {name:?} is not supported")))?,
    };
    Ok(Timestamp::Epoch { unit, rounded: boolean(epoch, "rounded")? })
}

fn fixed_zone(name: &str) -> Result<Zone> {
    if matches!(name, "UTC" | "GMT" | "Z" | "Etc/UTC" | "Etc/GMT" | "UT") { return Ok(Zone::Fixed(0)); }
    fixed_offset(name).map(Zone::Fixed)
        .ok_or_else(|| invalid(format!("the time zone {name:?} is not supported; use UTC or a fixed offset such as +01:00")))
}

/// `+01:00`, `-0530`, `+01`, optionally after `UTC` or `GMT`, in seconds east of UTC.
fn fixed_offset(text: &str) -> Option<i32> {
    let text = text.strip_prefix("UTC").or_else(|| text.strip_prefix("GMT")).unwrap_or(text);
    let digits = text.strip_prefix(['+', '-'])?.replace(':', "");
    let (hours, minutes) = offset_digits(&digits)?;
    step::offset_seconds(text.starts_with('+'), hours, minutes)
}

/// The hours and minutes that the digits of a fixed offset name.
fn offset_digits(digits: &str) -> Option<(i32, i32)> {
    if !digits.bytes().all(|byte| byte.is_ascii_digit()) { return None; }
    match step::offset_shape(digits.len()) {
        OffsetShape::Hours => Some((number(digits)?, 0)),
        OffsetShape::HoursMinutes => {
            let (hours, minutes) = digits.split_at(2);
            Some((number(hours)?, number(minutes)?))
        }
        OffsetShape::Refused => None,
    }
}

fn number(digits: &str) -> Option<i32> {
    digits.parse().ok()
}

type Characters<'a> = std::iter::Peekable<std::str::Chars<'a>>;

/// A `DateTimeFormatter` pattern, over the letters a log line's timestamp uses.
fn date_format(format: &str) -> Result<Vec<DatePart>> {
    let mut parts = Vec::new();
    let mut literal = String::new();
    let mut characters = format.chars().peekable();
    while let Some(character) = characters.next() {
        if character == '\'' {
            quoted_text(format, &mut characters, &mut literal)?;
        } else if character.is_ascii_alphabetic() {
            let field = date_field(format, character, &mut characters)?;
            push_literal(&mut parts, &mut literal);
            parts.push(field);
        } else {
            literal.push(character);
        }
    }
    push_literal(&mut parts, &mut literal);
    Ok(parts)
}

fn push_literal(parts: &mut Vec<DatePart>, literal: &mut String) {
    if !literal.is_empty() { parts.push(DatePart::Literal(std::mem::take(literal))); }
}

/// The field that `letter` starts, over all its repetitions.
fn date_field(format: &str, letter: char, characters: &mut Characters<'_>) -> Result<DatePart> {
    let mut count = 1;
    while characters.next_if_eq(&letter).is_some() { count += 1; }
    if step::field_supported(letter, count) { return Ok(DatePart::Field(letter, count)); }
    Err(invalid(format!("the timestamp format {format:?} uses {:?}, which is not supported", letter.to_string().repeat(count))))
}

/// Reads the text after an opening quote through the closing one. Two quotes stand for one, also outside of a text.
fn quoted_text(format: &str, characters: &mut Characters<'_>, literal: &mut String) -> Result<()> {
    if characters.next_if_eq(&'\'').is_some() { literal.push('\''); return Ok(()); }
    while let Some(character) = characters.next() {
        match step::quoted(character == '\'', characters.peek() == Some(&'\'')) {
            Quoted::Literal => literal.push(character),
            Quoted::Doubled => literal.extend(characters.next()),
            Quoted::End => return Ok(()),
        }
    }
    Err(invalid(format!("the timestamp format {format:?} has an unterminated quote")))
}

fn format_date(parts: &[DatePart], time: &DateTime<FixedOffset>) -> String {
    parts.iter().map(|part| match part {
        DatePart::Literal(text) => Cow::from(text.as_str()),
        DatePart::Field(letter, count) => Cow::from(date_field_text(*letter, *count, time)),
    }).collect()
}

fn date_field_text(letter: char, count: usize, time: &DateTime<FixedOffset>) -> String {
    match step::date_output(step::date_form(letter, count)) {
        DateOutput::Named(name) => time.format(name).to_string(),
        DateOutput::Offset => offset_text(letter, count, time.offset().fix().local_minus_utc()),
        DateOutput::Number(form) => date_number(form, count, time),
        DateOutput::Fraction => format!("{:09}", time.nanosecond().min(999_999_999)).chars().take(count).collect(),
        DateOutput::Empty => String::new(),
    }
}

fn date_number(form: DateNumber, count: usize, time: &DateTime<FixedOffset>) -> String {
    let value = match form {
        DateNumber::CenturyYear => i64::from(time.year()).rem_euclid(100),
        DateNumber::Year => i64::from(time.year()),
        DateNumber::Month => i64::from(time.month()),
        DateNumber::Day => i64::from(time.day()),
        DateNumber::Clock(clock) => i64::from(clock_number(clock, time)),
    };
    format!("{value:0count$}")
}

fn clock_number(clock: Clock, time: &DateTime<FixedOffset>) -> u32 {
    match clock {
        Clock::Hour => time.hour(),
        Clock::HalfDayHour => time.hour12().1,
        Clock::Minute => time.minute(),
        Clock::Second => time.second(),
    }
}

fn offset_text(letter: char, count: usize, offset: i32) -> String {
    let (west, hours, minutes) = step::offset_clock(offset);
    let sign = if west { '-' } else { '+' };
    match step::zone_form(letter, count, offset, minutes) {
        ZoneForm::Utc => "Z".to_owned(),
        ZoneForm::Hours => format!("{sign}{hours:02}"),
        ZoneForm::Colon => format!("{sign}{hours:02}:{minutes:02}"),
        ZoneForm::Compact => format!("{sign}{hours:02}{minutes:02}"),
    }
}

/// A `PatternLayout` pattern, over the converters a JSON template's pattern resolver uses.
fn pattern(text: &str) -> Result<Vec<Part>> {
    let mut parser = PatternParser { text, position: 0 };
    let parts = parser.parts(false)?;
    Ok(parts)
}

fn flush_literal(parts: &mut Vec<Part>, literal: &mut String) {
    if !literal.is_empty() { parts.push(Part::Literal(std::mem::take(literal))); }
}

struct PatternParser<'a> { text: &'a str, position: usize }
impl PatternParser<'_> {
    fn rest(&self) -> Result<&str> {
        self.text.get(self.position..).ok_or_else(|| invalid("invalid UTF-8 position in the log pattern"))
    }
    fn parts(&mut self, nested: bool) -> Result<Vec<Part>> {
        let mut parts = Vec::new();
        let mut literal = String::new();
        while let Some(character) = self.rest()?.chars().next() {
            match step::token(nested, character, self.rest()?.starts_with("%%"), character.len_utf8()) {
                Token::Close => break,
                Token::Emit(text, width) => { self.position += width; literal.push(text); }
                Token::Converter => {
                    self.position += 1;
                    let name = self.converter_name()?;
                    flush_literal(&mut parts, &mut literal);
                    parts.push(self.converter(&name)?);
                }
            }
        }
        flush_literal(&mut parts, &mut literal);
        Ok(parts)
    }
    fn converter_name(&mut self) -> Result<String> {
        let name: String = self.rest()?.chars().take_while(char::is_ascii_alphabetic).collect();
        if name.is_empty() { return Err(invalid(format!("the pattern {:?} has a converter RTDB does not support", self.text))); }
        self.position += name.len();
        Ok(name)
    }
    fn converter(&mut self, name: &str) -> Result<Part> {
        match name {
            "p" | "level" | "le" => self.level(),
            "c" | "logger" => { self.option()?; Ok(Part::Plain(Conversion::Event(EventField::Logger))) }
            "C" | "class" => { self.option()?; Ok(Part::Plain(Conversion::Event(EventField::Class))) }
            "replace" => self.replace(),
            name => plain_converter(name),
        }
    }
    /// The level with the names that its option gives it.
    fn level(&mut self) -> Result<Part> {
        let Some(options) = self.option()? else { return Ok(Part::Level(Vec::new())); };
        options.split(',').map(|entry| level_name(&options, entry)).collect::<Result<_>>().map(Part::Level)
    }
    fn replace(&mut self) -> Result<Part> {
        self.expect_open()?;
        let inner = self.parts(true)?;
        self.expect_close()?;
        let regex = self.option()?.ok_or_else(|| invalid("%replace needs a pattern"))?;
        let replacement = self.option()?.ok_or_else(|| invalid("%replace needs a replacement"))?;
        let whole = whole_literal(&regex).ok_or_else(|| invalid(format!("%replace supports only a whole literal match such as ^\\?\\.$, not {regex:?}")))?;
        Ok(Part::Replace { inner, whole, replacement })
    }
    fn expect_open(&mut self) -> Result<()> {
        if !self.rest()?.starts_with('{') { return Err(invalid(format!("the pattern {:?} is missing a {{", self.text))); }
        self.position += 1;
        Ok(())
    }
    fn expect_close(&mut self) -> Result<()> {
        if !self.rest()?.starts_with('}') { return Err(invalid(format!("the pattern {:?} is missing a }}", self.text))); }
        self.position += 1;
        Ok(())
    }
    fn option(&mut self) -> Result<Option<String>> {
        let Some(rest) = self.rest()?.strip_prefix('{') else { return Ok(None); };
        let (option, _) = rest.split_once('}').ok_or_else(|| invalid(format!("the pattern {:?} is missing a }}", self.text)))?;
        let option = option.to_owned();
        self.position += option.len() + 2;
        Ok(Some(option))
    }
}

/// One level and the name that `options` gives it.
fn level_name(options: &str, entry: &str) -> Result<(String, String)> {
    let (from, to) = entry.split_once('=').ok_or_else(|| invalid(format!("the level option {options:?} is not supported")))?;
    Ok((from.trim().to_ascii_uppercase(), to.trim().to_owned()))
}

/// A converter without options.
fn plain_converter(name: &str) -> Result<Part> {
    step::conversion(name).map(Part::Plain)
        .ok_or_else(|| invalid(format!("the pattern converter %{name} is not supported")))
}

/// The literal a `^…$` regular expression matches exactly, with `\` escapes; `None` for anything else.
fn whole_literal(regex: &str) -> Option<String> {
    let body = regex.strip_prefix('^')?.strip_suffix('$')?;
    let mut literal = String::new();
    let mut characters = body.chars();
    while let Some(character) = characters.next() {
        match step::regex_char(character) {
            RegexChar::Escape => literal.push(characters.next().and_then(|c| step::escaped(c, c.is_ascii_alphanumeric()))?),
            RegexChar::Refused => return None,
            RegexChar::Literal => literal.push(character),
        }
    }
    Some(literal)
}

fn render_parts(parts: &[Part], event: &Event<'_>, out: &mut String) {
    parts.iter().for_each(|part| match part {
        Part::Literal(text) => out.push_str(text),
        Part::Level(mapping) => out.push_str(renamed(mapping, event.level.as_str())),
        Part::Plain(conversion) => render_conversion(conversion, event, out),
        Part::Replace { inner, whole, replacement } => render_replaced(inner, whole, replacement, event, out),
    });
}

fn render_conversion(conversion: &Conversion, event: &Event<'_>, out: &mut String) {
    match conversion {
        Conversion::Newline => out.push('\n'),
        Conversion::Event(field) => out.push_str(&step::with_default(field.text(event), Cow::Borrowed("?"))),
        // Tracing events carry no method name.
        Conversion::Method => {}
    }
}

/// The name that `mapping` gives a level, or its own.
fn renamed<'a>(mapping: &'a [(String, String)], name: &'a str) -> &'a str {
    mapping.iter().find(|(from, _)| from == name).map_or(name, |(_, to)| to.as_str())
}

fn render_replaced(inner: &[Part], whole: &str, replacement: &str, event: &Event<'_>, out: &mut String) {
    let mut value = String::new();
    render_parts(inner, event, &mut value);
    out.push_str(if value == whole { replacement } else { &value });
}

impl EventField {
    /// What `event` says there, or `None` when it does not know it.
    fn text<'a>(self, event: &Event<'a>) -> Option<Cow<'a, str>> {
        if self == Self::Line { return event.line.map(|line| Cow::from(line.to_string())); }
        step::borrowed_field(self, event.logger, event.message, event.thread, event.file, event.module).map(Cow::from)
    }

    /// The same as JSON, where the line is a number.
    fn value(self, event: &Event<'_>) -> Option<Value> {
        if self == Self::Line { event.line.map(Value::from) } else { self.text(event).map(Value::from) }
    }
}

fn children_use_counter<'a>(mut children: impl Iterator<Item = &'a Node>) -> bool {
    children.any(Node::uses_counter)
}

impl Node {
    fn uses_counter(&self) -> bool {
        match self {
            Self::Resolver(resolver) => step::counts(resolver),
            Self::Object(fields) => children_use_counter(fields.iter().map(|(_, node)| node)),
            Self::Array(nodes) => children_use_counter(nodes.iter()),
            Self::Constant(_) => false,
        }
    }

    /// The node's value, or `None` when it resolves to nothing and its field is left out, as log4j leaves out a field whose resolver is not resolvable.
    fn resolve(&self, event: &Event<'_>) -> Option<Value> {
        match self {
            Self::Constant(value) => Some(value.clone()),
            Self::Array(nodes) => Some(Value::Array(nodes.iter().map(|node| step::with_default(node.resolve(event), Value::Null)).collect())),
            Self::Object(fields) => resolve_fields(fields, event),
            Self::Resolver(resolver) => resolver.resolve(event),
        }
    }
}

/// The object of the fields that resolve to something, or `None` when none does.
fn resolve_fields(fields: &[(String, Node)], event: &Event<'_>) -> Option<Value> {
    let mut object = Map::new();
    for (key, node) in fields {
        if let Node::Resolver(Resolver::Mdc { key: None, flatten: Some(prefix) }) = node {
            object.extend(event.context.iter().map(|(name, value)| (format!("{prefix}{name}"), Value::from(value.clone()))));
        } else if let Some(value) = node.resolve(event) {
            object.insert(key.clone(), value);
        }
    }
    (!object.is_empty()).then_some(Value::Object(object))
}

impl Timestamp {
    fn resolve(&self, event: &Event<'_>) -> Option<Value> {
        match self {
            Self::Pattern { format, zone } => {
                let offset = match zone {
                    Zone::Fixed(seconds) => FixedOffset::east_opt(*seconds)?,
                    Zone::Local => chrono::Local.offset_from_utc_datetime(&event.timestamp.naive_utc()).fix(),
                };
                Some(Value::from(format_date(format, &event.timestamp.with_timezone(&offset))))
            }
            Self::Epoch { unit, rounded } => Some(epoch_value(event.timestamp.timestamp_nanos_opt()?, *unit, *rounded)),
        }
    }
}

fn epoch_value(nanos: i64, unit: EpochUnit, rounded: bool) -> Value {
    let (form, divisor) = step::epoch_plan(unit, rounded);
    match form {
        EpochForm::Whole => Value::from(nanos.div_euclid(divisor)),
        EpochForm::Fraction => Value::from(nanos as f64 / divisor as f64),
        EpochForm::Rest => Value::from(nanos.rem_euclid(divisor)),
    }
}

impl LevelField {
    fn resolve(self, level: Level) -> Value {
        let code = step::severity_code(level == Level::ERROR, level == Level::WARN, level == Level::INFO);
        match self {
            Self::Name => Value::from(level.as_str()),
            Self::SeverityKeyword => Value::from(step::severity_keyword(code)),
            Self::SeverityCode => Value::from(code),
        }
    }
}

/// The value that the context of `event` has at `key`, or without a key the whole context.
fn resolve_context(key: Option<&str>, event: &Event<'_>) -> Option<Value> {
    let Some(key) = key else {
        let context = event.context.iter().map(|(name, value)| ((*name).to_owned(), Value::from(value.clone())));
        return (!event.context.is_empty()).then(|| Value::Object(context.collect()));
    };
    event.context.iter().find(|(name, _)| *name == key).map(|(_, value)| Value::from(value.clone()))
}

fn resolve_counter(start: i64, stringified: bool, counter: u64) -> Option<Value> {
    let value = step::counted(start, counter);
    if stringified { Some(Value::from(value.to_string())) } else { i64::try_from(value).ok().map(Value::from) }
}

fn resolve_pattern(parts: &[Part], event: &Event<'_>) -> Value {
    let mut out = String::new();
    render_parts(parts, event, &mut out);
    Value::from(out)
}

impl Basic {
    fn resolve(&self, event: &Event<'_>) -> Option<Value> {
        match self {
            Self::Level(field) => Some(field.resolve(event.level)),
            Self::Event(field) => field.value(event),
            Self::Absent => None,
            Self::EndOfBatch => Some(Value::Bool(false)),
        }
    }
}

impl Resolver {
    fn resolve(&self, event: &Event<'_>) -> Option<Value> {
        match self {
            Self::Timestamp(timestamp) => timestamp.resolve(event),
            Self::Basic(basic) => basic.resolve(event),
            Self::Mdc { key, .. } => resolve_context(key.as_deref(), event),
            Self::Counter { start, stringified } => resolve_counter(*start, *stringified, event.counter),
            Self::Pattern(parts) => Some(resolve_pattern(parts, event)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event<'a>(level: Level, context: &'a [(&'static str, String)]) -> Event<'a> {
        Event {
            timestamp: Utc.with_ymd_and_hms(2026, 11, 27, 9, 5, 7).unwrap() + chrono::Duration::nanoseconds(123_456_789),
            level, logger: "rtdb.node.database", message: "Slow", thread: "main", context,
            file: Some("node/src/database.rs"), line: Some(42), module: Some("rtdb_node::database"), counter: 3,
        }
    }

    #[test]
    fn date_fields_distinguish_names_numbers_and_fractional_digits() {
        let instant = event(Level::WARN, &[]).timestamp.fixed_offset();
        let parts = date_format("yy MMM MMMM dd HH:mm:ss.SSS").unwrap();
        assert_eq!(format_date(&parts, &instant), "26 Nov November 27 09:05:07.123");
        assert_eq!(LevelField::SeverityKeyword.resolve(Level::WARN), Value::from("WARNING"));
        assert_eq!(epoch_value(-1, EpochUnit::SecsNanos, false), Value::from(999_999_999));
    }

    #[test]
    fn unicode_literals_and_doubled_percent_preserve_converter_order() {
        let parts = pattern("α%%β%msg%n%M%line").unwrap();
        let mut out = String::new();
        render_parts(&parts, &event(Level::INFO, &[]), &mut out);
        assert_eq!(out, "α%βSlow\n42");
        assert_eq!(whole_literal(r"^\d$"), None);
        assert_eq!(whole_literal(r"^\.$").as_deref(), Some("."));
    }

    #[test]
    fn epoch_precedes_pattern_and_unknown_units_are_refused() {
        let template = JsonTemplate::parse("fixture", r#"{"t":{"$resolver":"timestamp","epoch":{"unit":"nanos"},"pattern":false}}"#).unwrap();
        let event = event(Level::INFO, &[]);
        assert_eq!(template.render(&event), serde_json::json!({"t": event.timestamp.timestamp_nanos_opt()}));
        assert!(JsonTemplate::parse("fixture", r#"{"t":{"$resolver":"timestamp","epoch":{"unit":""}}}"#).is_err());
    }

    #[test]
    fn only_a_counter_resolver_needs_the_event_counter() {
        let nested = JsonTemplate::parse("fixture", r#"{"nested":[{"$resolver":"counter"}]}"#).unwrap();
        let other = JsonTemplate::parse("fixture", r#"{"counter":[{"$resolver":"message"}]}"#).unwrap();
        assert!(nested.uses_counter());
        assert!(!other.uses_counter());
    }

    #[test]
    fn every_bundled_template_compiles() {
        for (uri, _) in BUNDLED { JsonTemplate::load(uri).unwrap(); }
    }

    #[test]
    fn a_file_template_is_read_and_its_resolvers_applied() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("my layout.json");
        std::fs::write(&path, r#"{
            "@timestamp": {"$resolver": "timestamp", "pattern": {"format": "yyyy-MM-dd HH:mm:ss,SSS XXX", "timeZone": "+01:00"}},
            "epochMillis": {"$resolver": "timestamp", "epoch": {"unit": "millis", "rounded": true}},
            "sev": {"$resolver": "level", "field": "severity", "severity": {"field": "code"}},
            "line": {"$resolver": "pattern", "pattern": "[%level] %logger - %msg"},
            "service": "rtdb",
            "seq": {"$resolver": "counter", "start": 10},
            "mdc": {"$resolver": "mdc", "flatten": {"prefix": "ctx."}}
        }"#).unwrap();
        let uri = format!("file://{}", path.display().to_string().replace(' ', "%20"));
        let template = JsonTemplate::load(&uri).unwrap();
        assert!(template.uses_counter());
        let context = [("database", "xtdb".to_owned())];
        let line = template.render(&event(Level::ERROR, &context));
        assert_eq!(line["@timestamp"], "2026-11-27 10:05:07,123 +01:00");
        assert_eq!(line["epochMillis"], 1_795_770_307_123i64);
        assert_eq!(line["sev"], 3);
        assert_eq!(line["line"], "[ERROR] rtdb.node.database - Slow");
        assert_eq!(line["service"], "rtdb");
        assert_eq!(line["seq"], 13);
        assert_eq!(line["ctx.database"], "xtdb");
        assert_eq!(line.as_object().unwrap().keys().next().map(String::as_str), Some("@timestamp"));
    }

    #[test]
    fn templates_rtdb_cannot_honour_refuse_startup() {
        for uri in ["rtdb:EcsLayout.json", "classpath:layout.json", "rtdb:GcpLayout.json", "rtdb:logging/AzureMonitorLayout.json", "https://example.com/layout.json", "file:relative.json", "file:///nonexistent/layout.json"] {
            assert_eq!(JsonTemplate::load(uri).unwrap_err().code.name, "rtdb.logging/json-template", "{uri}");
        }
        for template in [
            r#"{"x": {"$resolver": "map", "key": "a"}}"#,
            r#"{"x": {"$resolver": "thread", "field": "id"}}"#,
            r#"{"x": {"$resolver": "pattern", "pattern": "%X{a}"}}"#,
            r#"{"x": {"$resolver": "timestamp", "pattern": {"format": "yyyy G"}}}"#,
            r#"{"x": {"$resolver": "timestamp", "pattern": {"timeZone": "Europe/Paris"}}}"#,
            r#"[1]"#,
        ] {
            assert_eq!(JsonTemplate::parse("file:///t.json", template).unwrap_err().code.name, "rtdb.logging/json-template", "{template}");
        }
    }

    #[test]
    fn a_pattern_replacement_drops_an_unknown_location() {
        let parts = pattern("%replace{%C.%M}{^\\?\\.$}{}").unwrap();
        let mut unknown = event(Level::INFO, &[]);
        unknown.module = None;
        let mut out = String::new();
        render_parts(&parts, &unknown, &mut out);
        assert_eq!(out, "");
        assert_eq!(whole_literal("^\\?\\.$").as_deref(), Some("?."));
    }
}

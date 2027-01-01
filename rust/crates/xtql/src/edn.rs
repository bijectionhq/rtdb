#[path = "edn_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod edn_step;

use crate::xtql_step;
use edn_step::{CharDigits, Collection, HashForm, HashKind, Literal, Prefix, ReadKind, Unread};
use num_bigint::BigInt;
use num_traits::{ToPrimitive, Zero};
use rtdb_budget::DEFAULT_PARSE_WORK;
use rtdb_plan::SourceSpan;
use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Edn { pub span: SourceSpan, pub kind: EdnKind }

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum EdnKind {
    Nil, Bool(bool), Integer(i64), Float(f64), Decimal(String),
    /// An integer past `i64`, or one written with `N`, in base ten without leading zeros.
    BigInteger(String),
    String(String), Keyword(String), Symbol(String), Character(char),
    List(Vec<Edn>), Vector(Vec<Edn>), Set(Vec<Edn>), Map(Vec<(Edn, Edn)>),
    Tagged { tag: String, value: Box<Edn> },
    AnonymousFunction(Box<Edn>),
    Ratio(String),
}

impl Edn {
    pub fn symbol(&self) -> Option<&str> { if let EdnKind::Symbol(value) = &self.kind { Some(value) } else { None } }
    pub fn keyword(&self) -> Option<&str> { if let EdnKind::Keyword(value) = &self.kind { Some(value) } else { None } }
    pub fn vector(&self) -> Option<&[Edn]> { if let EdnKind::Vector(values) = &self.kind { Some(values) } else { None } }
    pub fn map(&self) -> Option<&[(Edn, Edn)]> { if let EdnKind::Map(values) = &self.kind { Some(values) } else { None } }
    pub fn option(&self, key: &str) -> Option<&Edn> { self.map()?.iter().find_map(|(name, value)| (name.keyword() == Some(key)).then_some(value)) }
}

/// Reads exactly one EDN form, retaining UTF-8 byte spans and distinctions used by XTQL binding.
/// Reader evaluation is unavailable; nesting deeper than 256 forms is rejected.
pub fn read(source: &str) -> Result<Edn> {
    read_with(source, None)
}

/// Reads exactly one EDN form, charging each allocated node and string payload to `credit` as it is constructed.
pub fn read_in(source: &str, credit: &rtdb_budget::credit::Credit) -> Result<Edn> {
    read_with(source, Some(credit))
}

fn read_with(source: &str, credit: Option<&rtdb_budget::credit::Credit>) -> Result<Edn> {
    let mut reader = Reader { source, offset: 0, depth: 0, work: 0, credit };
    reader.whitespace()?;
    let value = reader.form()?;
    reader.whitespace()?;
    if reader.offset != source.len() { return Err(reader.failure("Unexpected content after the query form")); }
    Ok(value)
}

struct Reader<'a> {
    source: &'a str,
    offset: usize,
    depth: usize,
    work: usize,
    credit: Option<&'a rtdb_budget::credit::Credit>,
}

impl<'a> Reader<'a> {
    fn charge(&self, bytes: usize) -> Result<()> {
        if let Some(credit) = self.credit {
            credit.charge(bytes)?;
        }
        Ok(())
    }

    fn charge_work(&mut self, units: usize) -> Result<()> {
        self.work = edn_step::work_after(self.work, units, DEFAULT_PARSE_WORK)
            .ok_or_else(|| self.failure("EDN form exceeds parse work budget"))?;
        Ok(())
    }

    fn failure(&self, message: impl rtdb_value::error::Wording) -> Anomaly {
        super::error(crate::errors::EDN_READER, message).with_context("offset", serde_json::json!(self.offset))
    }

    #[allow(clippy::indexing_slicing, reason = "The offset moves only past characters already read, so it stays on a character boundary in the source.")]
    fn rest(&self) -> &'a str { &self.source[self.offset..] }
    #[allow(clippy::indexing_slicing, reason = "The offset moves only past characters already read, so it stays on a character boundary in the source.")]
    fn since(&self, start: usize) -> &'a str { &self.source[start..self.offset] }

    fn peek(&self) -> Option<char> { self.rest().chars().next() }
    fn next(&mut self) -> Option<char> { let ch = self.peek()?; self.offset += ch.len_utf8(); Some(ch) }

    fn separators(&mut self) {
        while self.peek().is_some_and(|ch| edn_step::separates(ch, ch.is_whitespace())) { self.next(); }
    }

    fn whitespace(&mut self) -> Result<()> {
        loop {
            self.separators();
            let Some(discard) = edn_step::skip_form(self.peek() == Some(';'), self.rest().starts_with("#_")) else {
                return Ok(());
            };
            self.charge_work(1)?;
            if discard {
                self.offset += 2;
                self.form()?;
            } else {
                self.skip_comment();
            }
        }
    }

    fn skip_comment(&mut self) {
        while self.next().is_some_and(|ch| !edn_step::ends_comment(ch)) {}
    }

    fn form(&mut self) -> Result<Edn> {
        if !xtql_step::nesting_depth_allowed(self.depth) { return Err(self.failure("EDN nesting exceeds 256 forms")); }
        self.charge_work(1)?;
        self.charge(std::mem::size_of::<Edn>())?;
        self.depth += 1;
        self.whitespace()?;
        let start = self.offset;
        let ch = self.next().ok_or_else(|| self.failure("Expected an EDN form"))?;
        let kind = self.read_kind(ch, start)?;
        self.depth -= 1;
        Ok(Edn { span: SourceSpan { start, end: self.offset }, kind })
    }

    fn read_kind(&mut self, ch: char, start: usize) -> Result<EdnKind> {
        match edn_step::read_kind(edn_step::form_kind(ch)) {
            ReadKind::Collection(collection) => self.collection(collection),
            ReadKind::Literal(literal) => self.literal(literal),
            ReadKind::Prefix(kind) => self.prefix(kind, start),
            ReadKind::Closing => Err(self.failure("Unexpected closing delimiter")),
            ReadKind::Token => self.word(ch),
        }
    }

    fn prefix(&mut self, kind: Prefix, start: usize) -> Result<EdnKind> {
        match kind {
            Prefix::Dispatch => self.dispatched(),
            Prefix::Quote => self.quoted(start),
            Prefix::Metadata => self.metadata(),
        }
    }

    fn hash_form(&mut self, kind: HashForm) -> Result<EdnKind> {
        match kind {
            HashForm::Function => self.form().map(|form| EdnKind::AnonymousFunction(Box::new(form))),
            HashForm::Symbolic => self.symbolic(),
            HashForm::Metadata => { self.next(); self.metadata() }
            HashForm::Tagged => self.tagged(),
        }
    }

    fn collection(&mut self, collection: Collection) -> Result<EdnKind> {
        match collection {
            Collection::List => self.sequence(')').map(EdnKind::List),
            Collection::Vector => self.sequence(']').map(EdnKind::Vector),
            Collection::Map => self.map(None),
        }
    }

    fn literal(&mut self, literal: Literal) -> Result<EdnKind> {
        match literal {
            Literal::Text => {
                let text = self.string()?;
                self.charge(text.len())?;
                Ok(EdnKind::String(text))
            }
            Literal::Keyword => {
                let token = self.token();
                if !edn_step::explicit_keyword(token.is_empty(), token.starts_with(':')) { return Err(self.failure("Keyword requires an explicit name")); }
                self.charge(token.len())?;
                Ok(EdnKind::Keyword(token.into()))
            }
            Literal::Character => self.character().map(EdnKind::Character),
        }
    }

    /// The form after a `#`.
    fn dispatched(&mut self) -> Result<EdnKind> {
        match edn_step::hash_kind(edn_step::dispatch(self.peek())) {
            HashKind::NamespacedMap => self.namespaced_map(),
            HashKind::Set => self.set(),
            HashKind::HashForm(kind) => self.hash_form(kind),
            HashKind::Unread(form) => Err(self.failure(unread(form))),
        }
    }

    fn namespaced_map(&mut self) -> Result<EdnKind> {
        self.next();
        let namespace = self.form()?;
        let EdnKind::Symbol(namespace) = namespace.kind else { return Err(self.failure("Namespaced map requires an unqualified namespace symbol")); };
        if namespace.contains('/') && namespace != "/" { return Err(self.failure("Namespaced map namespace must be unqualified")); }
        self.separators();
        if self.next() != Some('{') { return Err(self.failure("Namespaced map requires a map literal")); }
        self.map(Some(&namespace))
    }

    fn set(&mut self) -> Result<EdnKind> {
        self.next();
        let values = self.sequence('}')?;
        let mut seen = BTreeSet::new();
        for value in &values {
            let key = self.canonical_key(value)?;
            if !seen.insert(key) {
                return Err(self.failure("Duplicate EDN set element"));
            }
        }
        Ok(EdnKind::Set(values))
    }

    fn symbolic(&mut self) -> Result<EdnKind> {
        self.next();
        match self.token() {
            "Inf" => Ok(EdnKind::Float(f64::INFINITY)),
            "-Inf" => Ok(EdnKind::Float(f64::NEG_INFINITY)),
            "NaN" => Ok(EdnKind::Float(f64::NAN)),
            _ => Err(self.failure("Unknown symbolic floating-point literal")),
        }
    }

    fn tagged(&mut self) -> Result<EdnKind> {
        let tag = self.token().to_owned();
        if tag.is_empty() { return Err(self.failure("Tagged value requires a tag name")); }
        Ok(EdnKind::Tagged { tag, value: Box::new(self.form()?) })
    }

    fn quoted(&mut self, start: usize) -> Result<EdnKind> {
        let symbol = Edn { span: SourceSpan { start, end: start + 1 }, kind: EdnKind::Symbol("quote".into()) };
        Ok(EdnKind::List(vec![symbol, self.form()?]))
    }

    /// A number, a word with a meaning of its own, or a symbol, after its first character.
    fn word(&mut self, first: char) -> Result<EdnKind> {
        let rest = self.token();
        self.charge(rest.len().saturating_add(first.len_utf8()))?;
        let token = format!("{first}{rest}");
        if token == "nil" { return Ok(EdnKind::Nil); }
        if let Some(value) = edn_step::boolean_word(token == "true", token == "false") {
            return Ok(EdnKind::Bool(value));
        }
        if numeric_token(&token) { return parse_number(&token).map_err(|message| self.failure(message)); }
        Ok(EdnKind::Symbol(token))
    }

    fn map(&mut self, namespace: Option<&str>) -> Result<EdnKind> {
        let mut values = self.sequence('}')?.into_iter();
        let mut pairs: Vec<(Edn, Edn)> = Vec::new();
        let mut seen = BTreeSet::new();
        while let Some(mut key) = values.next() {
            let value = values.next().ok_or_else(|| self.failure("Map requires an even number of forms"))?;
            if let Some(namespace) = namespace {
                qualify_map_key(&mut key.kind, namespace);
            }
            let canonical = self.canonical_key(&key)?;
            if !seen.insert(canonical) {
                return Err(self.failure("Duplicate EDN map key"));
            }
            pairs.push((key, value));
        }
        Ok(EdnKind::Map(pairs))
    }

    /// Two forms are equal exactly if their keys are: a list equals a vector, and the order of a set or a map does not count.
    fn canonical_key(&mut self, form: &Edn) -> Result<CanonicalKey> {
        self.charge_work(1)?;
        Ok(match &form.kind {
            EdnKind::List(values) | EdnKind::Vector(values) => CanonicalKey::Sequence(self.canonical_keys(values)?),
            EdnKind::Set(values) => CanonicalKey::Set(self.canonical_keys(values)?),
            EdnKind::Map(entries) => CanonicalKey::Map(self.canonical_entries(entries)?),
            other => self.non_collection_key(other)?,
        })
    }

    fn non_collection_key(&mut self, kind: &EdnKind) -> Result<CanonicalKey> {
        Ok(match kind {
            EdnKind::Tagged { tag, value } => CanonicalKey::Tagged { tag: tag.clone(), value: Box::new(self.canonical_key(value)?) },
            EdnKind::AnonymousFunction(body) => CanonicalKey::AnonymousFunction(Box::new(self.canonical_key(body)?)),
            atom => atom_key(atom)?,
        })
    }

    fn canonical_keys<Keys: FromIterator<CanonicalKey>>(&mut self, forms: &[Edn]) -> Result<Keys> {
        forms.iter().map(|form| self.canonical_key(form)).collect()
    }

    fn canonical_entries(&mut self, entries: &[(Edn, Edn)]) -> Result<BTreeMap<CanonicalKey, CanonicalKey>> {
        entries.iter().map(|(key, value)| Ok((self.canonical_key(key)?, self.canonical_key(value)?))).collect()
    }

    fn sequence(&mut self, end: char) -> Result<Vec<Edn>> {
        let mut values = Vec::new();
        loop {
            self.whitespace()?;
            match self.peek() {
                Some(ch) if ch == end => { self.next(); return Ok(values); }
                None => return Err(self.failure(format!("Missing closing delimiter {end}"))),
                _ => values.push(self.form()?),
            }
        }
    }

    fn token(&mut self) -> &'a str {
        let start = self.offset;
        while self.peek().is_some_and(|ch| edn_step::continues_token(ch, ch.is_whitespace(), true)) { self.next(); }
        self.since(start)
    }

    fn metadata(&mut self) -> Result<EdnKind> {
        self.form()?;
        Ok(self.form()?.kind)
    }

    fn character(&mut self) -> Result<char> {
        let start = self.offset;
        let first = self.next().ok_or_else(|| self.failure("Empty character literal"))?;
        self.token();
        let token = self.since(start);
        if token.len() == first.len_utf8() {
            return Ok(first);
        }
        if let Some(character) = named_character(token) { return Ok(character); }
        self.character_code(first, token)
    }

    fn character_code(&self, first: char, token: &str) -> Result<char> {
        let digits = token.strip_prefix(['u', 'o']).ok_or_else(|| self.failure("Invalid character literal"))?;
        match edn_step::char_digits(first, digits.chars().count()) {
            CharDigits::Unicode => self.numbered_character(digits, true),
            CharDigits::Octal => self.numbered_character(digits, false),
            CharDigits::Neither => Err(self.failure("Invalid character literal")),
        }
    }

    fn numbered_character(&self, digits: &str, is_unicode: bool) -> Result<char> {
        let radix = if is_unicode { 16 } else { 8 };
        let value = digits.chars()
            .try_fold(0, |value, ch| edn_step::shifted(value, is_unicode, edn_digit(ch, radix)?))
            .ok_or_else(|| self.failure("Invalid numeric character literal"))?;
        char::from_u32(value)
            .filter(|_| xtql_step::char_literal_in_range(is_unicode, value))
            .ok_or_else(|| self.failure("Character literal is out of range"))
    }

    fn string(&mut self) -> Result<String> {
        let mut result = String::new();
        loop {
            match self.next().ok_or_else(|| self.failure("Unterminated string"))? {
                '"' => return Ok(result),
                '\\' => result.push(self.escaped()?),
                ch => result.push(ch),
            }
        }
    }

    /// The character that the text after a backslash writes.
    fn escaped(&mut self) -> Result<char> {
        let ch = self.next().ok_or_else(|| self.failure("Unterminated escape"))?;
        if let Some(character) = edn_step::letter_escape(ch) { return Ok(character); }
        if ch == 'u' { return self.unicode_character(); }
        if rtdb_storage_encoding::decimal_text::decimal_digit(ch).is_some() { return self.octal_character(ch); }
        Err(self.failure("Unknown string escape"))
    }

    fn unicode_character(&mut self) -> Result<char> {
        let mut code = self.unicode_escape()?;
        if xtql_step::is_high_surrogate(code) {
            if self.next() != Some('\\') || self.next() != Some('u') { return Err(self.failure("High surrogate requires a following low surrogate")); }
            let low = self.unicode_escape()?;
            code = xtql_step::surrogate_codepoint(code, low).ok_or_else(|| self.failure("Invalid low surrogate"))?;
        }
        char::from_u32(code).ok_or_else(|| self.failure("Unicode escape is not a scalar value"))
    }

    fn octal_character(&mut self, first: char) -> Result<char> {
        let mut value = edn_digit(first, 8).ok_or_else(|| self.failure("Invalid octal escape"))?;
        for _ in 1..3 {
            let Some(next) = self.peek().filter(|ch| edn_step::continues_token(*ch, ch.is_whitespace(), false)) else { break };
            value = edn_digit(next, 8).and_then(|digit| edn_step::shifted(value, false, digit)).ok_or_else(|| self.failure("Invalid octal escape"))?;
            self.next();
        }
        u8::try_from(value).map(char::from).map_err(|_| self.failure("Octal escape must be in the range 0 through 377"))
    }

    fn unicode_escape(&mut self) -> Result<u32> {
        let mut code = 0;
        for _ in 0..4 {
            code = self.next()
                .and_then(|ch| edn_digit(ch, 16))
                .and_then(|digit| edn_step::shifted(code, true, digit))
                .ok_or_else(|| self.failure("Invalid Unicode escape"))?;
        }
        Ok(code)
    }
}

fn qualify_map_key(kind: &mut EdnKind, namespace: &str) {
    if let EdnKind::Keyword(name) | EdnKind::Symbol(name) = kind {
        if name == "/" || !name.contains('/') { *name = format!("{namespace}/{name}"); }
        else if let Some(("_", local)) = name.rsplit_once('/') { *name = local.to_owned(); }
    }
}

fn unread(form: Unread) -> &'static str {
    match form {
        Unread::Evaluation => "Reader evaluation is not an EDN operation",
        Unread::Conditional => "Reader conditionals are not supported",
        Unread::Regex => "Regex objects are not EDN literals; use a string pattern",
        Unread::Object => "Unreadable object form",
    }
}

fn named_character(name: &str) -> Option<char> {
    edn_step::character_name(
        name == "newline", name == "space", name == "tab",
        name == "return", name == "backspace", name == "formfeed",
    )
}

fn edn_digit(ch: char, radix: u32) -> Option<u32> {
    let digit = edn_step::full_width_letter(u32::from(ch))
        .or_else(|| ch.to_digit(16))
        .or_else(|| rtdb_storage_encoding::decimal_text::decimal_digit(ch).map(u32::from))?;
    xtql_step::edn_radix_digit(digit, radix)
}

fn numeric_token(value: &str) -> bool {
    let value = value.strip_prefix(['+', '-']).unwrap_or(value);
    value.chars().next().and_then(rtdb_storage_encoding::decimal_text::decimal_digit).is_some()
}

const TOO_LONG: &str = "An exact number has at most 1024 digits";

type Parsed<T> = std::result::Result<T, &'static str>;

fn parse_number(value: &str) -> Parsed<EdnKind> {
    if !value.is_ascii() { return Err("Invalid numeric literal"); }
    if let Some(value) = value.strip_suffix('M') { return decimal(value); }
    if let Some(value) = value.strip_suffix('N') { return Ok(EdnKind::BigInteger(integer_token(value)?.to_string())); }
    unsuffixed_number(value)
}

fn unsuffixed_number(value: &str) -> Parsed<EdnKind> {
    match integer_token(value) {
        Ok(parsed) => Ok(narrowest(&parsed)),
        Err(TOO_LONG) => Err(TOO_LONG),
        Err(_invalid_integer) => ratio_or_float(value),
    }
}

fn decimal(value: &str) -> Parsed<EdnKind> {
    if !edn_step::digits_fit(value.len()) { return Err(TOO_LONG); }
    if rtdb_storage_encoding::decimal_text::decimal_text_scale(value).is_err() { return Err("Invalid decimal literal"); }
    Ok(EdnKind::Decimal(value.into()))
}

fn narrowest(value: &BigInt) -> EdnKind {
    match value.to_i64() { Some(value) => EdnKind::Integer(value), None => EdnKind::BigInteger(value.to_string()) }
}

/// A number that is no integer.
fn ratio_or_float(value: &str) -> Parsed<EdnKind> {
    if let Some((numerator, denominator)) = value.split_once('/') {
        return parse_ratio(numerator, denominator);
    }
    if value.contains(['.', 'e', 'E']) { return value.parse().map(EdnKind::Float).map_err(|_| "Invalid floating-point literal"); }
    Err("Invalid integer literal")
}

fn parse_ratio(numerator: &str, denominator: &str) -> Parsed<EdnKind> {
    let (numerator, denominator) = ratio_operands(numerator, denominator)?;
    // The width of each original operand determines the class of an integral ratio.
    let wide = edn_step::ratio_is_wide(numerator.magnitude().bits(), denominator.magnitude().bits());
    let (numerator, denominator) = reduced(numerator, denominator);
    if denominator != BigInt::from(1) { return Ok(EdnKind::Ratio(format!("{numerator}/{denominator}"))); }
    Ok(if wide { EdnKind::BigInteger(numerator.to_string()) } else { narrowest(&numerator) })
}

fn ratio_operands(numerator: &str, denominator: &str) -> Parsed<(BigInt, BigInt)> {
    let (_, unsigned) = signed(numerator);
    if !edn_step::ratio_syntax(decimal_digits(unsigned), decimal_digits(denominator)) { return Err("Invalid ratio literal"); }
    if !edn_step::digits_fit(unsigned.len().max(denominator.len())) { return Err(TOO_LONG); }
    let numerator = numerator.parse::<BigInt>().map_err(|_| "Invalid ratio numerator")?;
    let denominator = denominator.parse::<BigInt>().map_err(|_| "Invalid ratio denominator")?;
    if denominator.is_zero() { return Err("Ratio denominator is zero"); }
    Ok((numerator, denominator))
}

fn decimal_digits(text: &str) -> bool {
    !text.is_empty() && text.bytes().all(|byte| byte.is_ascii_digit())
}

/// The ratio in lowest terms, with a denominator above zero.
fn reduced(numerator: BigInt, denominator: BigInt) -> (BigInt, BigInt) {
    let zero = BigInt::from(0);
    let (numerator, denominator) = if denominator < zero { (-numerator, -denominator) } else { (numerator, denominator) };
    let (mut a, mut b) = (if numerator < zero { -&numerator } else { numerator.clone() }, denominator.clone());
    while !b.is_zero() {
        let r = &a % &b;
        a = b;
        b = r;
    }
    if a > BigInt::from(1) { (numerator / &a, denominator / &a) } else { (numerator, denominator) }
}

fn integer_token(value: &str) -> Parsed<BigInt> {
    let (negative, unsigned) = signed(value);
    let (digits, radix) = radix_digits(unsigned)?;
    if !edn_step::valid_digits(digits.is_empty(), digits.chars().all(|ch| ch.is_digit(radix))) { return Err("Invalid integer literal"); }
    if !edn_step::digits_fit(digits.len()) { return Err(TOO_LONG); }
    let parsed = BigInt::parse_bytes(digits.as_bytes(), radix).ok_or("Invalid integer literal")?;
    Ok(if negative { -parsed } else { parsed })
}

/// Whether an integer is negative, and its text without the sign.
fn signed(value: &str) -> (bool, &str) {
    if let Some(value) = value.strip_prefix('-') { return (true, value); }
    (false, value.strip_prefix('+').unwrap_or(value))
}

/// The digits of an integer without a sign, and the radix that its prefix names.
fn radix_digits(unsigned: &str) -> Parsed<(&str, u32)> {
    if let Some(hex) = unsigned.strip_prefix("0x").or_else(|| unsigned.strip_prefix("0X")) { return Ok((hex, 16)); }
    if let Some((radix, digits)) = unsigned.split_once(['r', 'R']) { return Ok((digits, named_radix(radix)?)); }
    if let Some(octal) = unsigned.strip_prefix('0').filter(|octal| !octal.is_empty()) { return Ok((octal, 8)); }
    Ok((unsigned, 10))
}

fn named_radix(radix: &str) -> Parsed<u32> {
    if !edn_step::radix_text(radix.len(), radix.starts_with('0'), decimal_digits(radix)) { return Err("Invalid integer radix"); }
    let radix: u32 = radix.parse().map_err(|_| "Invalid integer radix")?;
    if !edn_step::radix_allowed(radix) { return Err("Integer radix must be between 2 and 36"); }
    Ok(radix)
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum CanonicalKey {
    Nil,
    Bool(bool),
    Integer(String),
    Float(u64),
    /// Whether it is negative, its significant digits, and the power of ten behind them.
    Decimal(bool, Vec<u8>, i128),
    String(String),
    Keyword(String),
    Symbol(String),
    Character(char),
    Sequence(Vec<CanonicalKey>),
    Set(BTreeSet<CanonicalKey>),
    Map(BTreeMap<CanonicalKey, CanonicalKey>),
    Tagged { tag: String, value: Box<CanonicalKey> },
    AnonymousFunction(Box<CanonicalKey>),
    Ratio(String),
}

fn atom_key(atom: &EdnKind) -> Result<CanonicalKey> {
    Ok(match atom {
        EdnKind::Nil => CanonicalKey::Nil,
        EdnKind::Bool(value) => CanonicalKey::Bool(*value),
        EdnKind::Character(value) => CanonicalKey::Character(*value),
        other => text_or_number_key(other)?,
    })
}

fn text_or_number_key(atom: &EdnKind) -> Result<CanonicalKey> {
    Ok(match atom {
        EdnKind::String(value) => CanonicalKey::String(value.clone()),
        EdnKind::Keyword(value) => CanonicalKey::Keyword(value.clone()),
        EdnKind::Symbol(value) => CanonicalKey::Symbol(value.clone()),
        number => number_key(number)?,
    })
}

/// An integer has one key, however wide it is held.
fn number_key(number: &EdnKind) -> Result<CanonicalKey> {
    match number {
        EdnKind::Integer(value) => Ok(CanonicalKey::Integer(value.to_string())),
        EdnKind::BigInteger(value) => Ok(CanonicalKey::Integer(value.clone())),
        other => fractional_key(other),
    }
}

fn fractional_key(number: &EdnKind) -> Result<CanonicalKey> {
    match number {
        EdnKind::Float(value) => Ok(CanonicalKey::Float(rtdb_scalar::float_order::f64_key(*value))),
        EdnKind::Decimal(value) => canonical_decimal(value),
        EdnKind::Ratio(value) => Ok(CanonicalKey::Ratio(value.clone())),
        _ => Err(super::error(crate::errors::EDN_READER, "Form has no key to compare it by")),
    }
}

/// The key of a decimal, which `1.0M`, `1.00M` and `1e0M` share, as `0.00M` and `-0.0M` do.
/// It expands no exponent.
fn canonical_decimal(text: &str) -> Result<CanonicalKey> {
    let scale = rtdb_storage_encoding::decimal_text::decimal_text_scale(text)?;
    let (negative, unsigned) = signed(text);
    let mut digits: Vec<u8> = unsigned.bytes().take_while(|byte| !matches!(byte, b'e' | b'E')).filter(|byte| *byte != b'.').collect();
    let Some((start, end)) = edn_step::significant(&digits) else { return Ok(CanonicalKey::Decimal(false, Vec::new(), 0)); };
    let power = edn_step::decimal_power(scale, digits.len() - end);
    digits.truncate(end);
    digits.drain(..start);
    Ok(CanonicalKey::Decimal(negative, digits, power))
}

#[cfg(test)]
mod credit_tests {
    use super::*;
    use rtdb_budget::{credit::Credit, memory::MemoryBudget};

    #[test]
    fn an_exact_number_has_a_limit_on_its_digits() {
        let digits = |count: usize| "9".repeat(count);
        for number in [digits(1024), digits(1024) + "N", digits(1023) + "M", format!("0x{}", "e".repeat(1024)), format!("{}/7", digits(1024))] {
            assert!(parse_number(&number).is_ok(), "{number}");
        }
        for number in [digits(1025), digits(1025) + "N", digits(1025) + "M", format!("0x{}", "e".repeat(1025)), format!("{}/7", digits(1025)), format!("1/{}", digits(1025))] {
            assert_eq!(parse_number(&number).err(), Some(TOO_LONG), "{number}");
        }
        assert!(matches!(parse_number(&format!("0.{}", digits(2000))), Ok(EdnKind::Float(_))));
    }

    #[test]
    fn read_in_charges_credit_and_refuses_when_budget_is_exhausted() {
        let budget = MemoryBudget::new(64);
        let credit = Credit::with_chunk(&budget, 0);
        let err = read_in("(-> (from :docs [a b c d e f]) (where (= a \"a very long string literal exceeding sixty four bytes\")))", &credit).unwrap_err();
        assert_eq!(err.code.name, "rtdb/memory-budget-exceeded");
        drop(credit);
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn float_keys_follow_canonical_float_order_for_nan_and_signed_zero() {
        assert_eq!(read("#{##NaN ##NaN}").unwrap_err().message.as_deref(), Some("Duplicate EDN set element"));
        assert_eq!(read("{##NaN 1 ##NaN 2}").unwrap_err().message.as_deref(), Some("Duplicate EDN map key"));
        assert!(matches!(read("#{-0.0 0.0}").unwrap().kind, EdnKind::Set(items) if items.len() == 2));
        assert!(matches!(read("{-0.0 1 0.0 2}").unwrap().kind, EdnKind::Map(pairs) if pairs.len() == 2));
    }

    #[test]
    fn canonical_decimal_and_nested_collections_detect_duplicates_in_n_log_n() {
        for duplicate in [
            "#{1.0M 1.00M}",
            "#{0.0M -0.00M}",
            "#{1e2M 100M}",
            "#{1E+2147483648M 10E+2147483647M}",
            "#{+0.0120M 12e-3M}",
            "#{#{1 2} #{2 1}}",
            "#{{:a 1 :b 2} {:b 2 :a 1}}",
        ] {
            assert_eq!(read(duplicate).unwrap_err().message.as_deref(), Some("Duplicate EDN set element"), "{duplicate}");
        }
        let mut large = String::from("#{");
        for i in 0..10_000 {
            large.push_str(&format!("{i}.0M "));
        }
        large.push('}');
        let EdnKind::Set(items) = read(&large).unwrap().kind else { panic!("expected set") };
        assert_eq!(items.len(), 10_000);
    }

    #[test]
    fn parse_work_budget_refuses_oversized_edn_inputs() {
        let mut huge = String::from("[");
        for _ in 0..=DEFAULT_PARSE_WORK {
            huge.push_str("1 ");
        }
        huge.push(']');
        let error = read(&huge).unwrap_err();
        assert_eq!(error.code, crate::errors::EDN_READER);
        assert_eq!(error.message.as_deref(), Some("EDN form exceeds parse work budget"));
    }
}

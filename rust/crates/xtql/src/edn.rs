use crate::xtql_step;
use num_bigint::BigInt;
use num_traits::{ToPrimitive, Zero};
use rtdb_plan::SourceSpan;
use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Edn { pub span: SourceSpan, pub kind: EdnKind }

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum EdnKind {
    Nil, Bool(bool), Integer(i64), Float(f64), Decimal(String), BigInteger(String),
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
    let mut reader = Reader { source, offset: 0, depth: 0, credit };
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
    credit: Option<&'a rtdb_budget::credit::Credit>,
}

impl<'a> Reader<'a> {
    fn charge(&self, bytes: usize) -> Result<()> {
        if let Some(credit) = self.credit {
            credit.charge(bytes)?;
        }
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

    fn whitespace(&mut self) -> Result<()> {
        loop {
            while self.peek().is_some_and(|ch| ch.is_whitespace() || ch == ',') { self.next(); }
            if self.peek() == Some(';') {
                while self.next().is_some_and(|ch| ch != '\n' && ch != '\r') {}
            } else if self.rest().starts_with("#_") {
                self.offset += 2;
                self.form()?;
            } else { return Ok(()); }
        }
    }

    fn form(&mut self) -> Result<Edn> {
        if !xtql_step::nesting_depth_allowed(self.depth) { return Err(self.failure("EDN nesting exceeds 256 forms")); }
        self.charge(std::mem::size_of::<Edn>())?;
        self.depth += 1;
        self.whitespace()?;
        let start = self.offset;
        let ch = self.next().ok_or_else(|| self.failure("Expected an EDN form"))?;
        let kind = match ch {
            '(' => EdnKind::List(self.sequence(')')?),
            '[' => EdnKind::Vector(self.sequence(']')?),
            '{' => self.map(None)?,
            '"' => {
                let s = self.string()?;
                self.charge(s.len())?;
                EdnKind::String(s)
            }
            ':' => {
                let token = self.token();
                if token.is_empty() || token.starts_with(':') { return Err(self.failure("Keyword requires an explicit name")); }
                self.charge(token.len())?;
                EdnKind::Keyword(token.into())
            }
            '\\' => EdnKind::Character(self.character()?),
            '#' => match self.peek() {
                Some(':') => {
                    self.next();
                    let namespace = self.form()?;
                    let EdnKind::Symbol(namespace) = namespace.kind else { return Err(self.failure("Namespaced map requires an unqualified namespace symbol")); };
                    if namespace.contains('/') && namespace != "/" { return Err(self.failure("Namespaced map namespace must be unqualified")); }
                    while self.peek().is_some_and(|ch| ch.is_whitespace() || ch == ',') { self.next(); }
                    if self.next() != Some('{') { return Err(self.failure("Namespaced map requires a map literal")); }
                    self.map(Some(&namespace))?
                }
                Some('{') => {
                    self.next();
                    let values = self.sequence('}')?;
                    for (index, value) in values.iter().enumerate() {
                        if values.iter().take(index).any(|existing| same_form(existing, value)) { return Err(self.failure("Duplicate EDN set element")); }
                    }
                    EdnKind::Set(values)
                }
                Some('(') => {
                    let value = self.form()?;
                    EdnKind::AnonymousFunction(Box::new(value))
                }
                Some('#') => {
                    self.next();
                    let value = match self.token() { "Inf" => f64::INFINITY, "-Inf" => f64::NEG_INFINITY, "NaN" => f64::NAN, _ => return Err(self.failure("Unknown symbolic floating-point literal")) };
                    EdnKind::Float(value)
                }
                Some('=') => return Err(self.failure("Reader evaluation is not an EDN operation")),
                Some('?') => return Err(self.failure("Reader conditionals are not supported")),
                Some('"') => return Err(self.failure("Regex objects are not EDN literals; use a string pattern")),
                Some('<') => return Err(self.failure("Unreadable object form")),
                Some('^') => { self.next(); self.metadata()? }
                _ => {
                    let tag = self.token().to_owned();
                    if tag.is_empty() { return Err(self.failure("Tagged value requires a tag name")); }
                    EdnKind::Tagged { tag, value: Box::new(self.form()?) }
                }
            },
            '\'' => {
                let symbol = Edn { span: SourceSpan { start, end: start + 1 }, kind: EdnKind::Symbol("quote".into()) };
                EdnKind::List(vec![symbol, self.form()?])
            }
            '^' => self.metadata()?,
            ')' | ']' | '}' => return Err(self.failure("Unexpected closing delimiter")),
            _ => {
                let rest = self.token();
                self.charge(rest.len().saturating_add(ch.len_utf8()))?;
                let token = format!("{ch}{rest}");
                match token.as_str() {
                    "nil" => EdnKind::Nil,
                    "true" => EdnKind::Bool(true),
                    "false" => EdnKind::Bool(false),
                    token if numeric_token(token) => parse_number(token).map_err(|message| self.failure(message))?,
                    _ => EdnKind::Symbol(token),
                }
            }
        };
        self.depth -= 1;
        Ok(Edn { span: SourceSpan { start, end: self.offset }, kind })
    }

    fn map(&mut self, namespace: Option<&str>) -> Result<EdnKind> {
        let mut values = self.sequence('}')?.into_iter();
        let mut pairs: Vec<(Edn, Edn)> = Vec::new();
        while let Some(mut key) = values.next() {
            let value = values.next().ok_or_else(|| self.failure("Map requires an even number of forms"))?;
            if let Some(namespace) = namespace {
                qualify_map_key(&mut key.kind, namespace);
            }
            if pairs.iter().any(|(existing, _)| same_form(existing, &key)) { return Err(self.failure("Duplicate EDN map key")); }
            pairs.push((key, value));
        }
        Ok(EdnKind::Map(pairs))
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
        while self.peek().is_some_and(|ch| !ch.is_whitespace() && ch != ',' && !(reader_macro(ch) && ch != '#')) { self.next(); }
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
        let numeric = |digits: &str, radix, is_unicode| {
            let value = digits.chars().try_fold(0, |value, ch| {
                edn_digit(ch, radix).map(|digit| value * radix + digit)
            }).ok_or_else(|| self.failure("Invalid numeric character literal"))?;
            char::from_u32(value).filter(|_| xtql_step::char_literal_in_range(is_unicode, value)).ok_or_else(|| self.failure("Character literal is out of range"))
        };
        match token {
            "newline" => Ok('\n'),
            "space" => Ok(' '),
            "tab" => Ok('\t'),
            "return" => Ok('\r'),
            "backspace" => Ok('\u{8}'),
            "formfeed" => Ok('\u{c}'),
            _ => match token.strip_prefix(['u', 'o']) {
                Some(digits) if first == 'u' && digits.chars().count() == 4 => numeric(digits, 16, true),
                Some(digits) if first == 'o' && digits.chars().count() <= 3 => numeric(digits, 8, false),
                _ => Err(self.failure("Invalid character literal")),
            },
        }
    }

    fn string(&mut self) -> Result<String> {
        let mut result = String::new();
        loop {
            match self.next().ok_or_else(|| self.failure("Unterminated string"))? {
                '"' => return Ok(result),
                '\\' => match self.next().ok_or_else(|| self.failure("Unterminated escape"))? {
                    'n' => result.push('\n'), 'r' => result.push('\r'), 't' => result.push('\t'),
                    'b' => result.push('\u{8}'), 'f' => result.push('\u{c}'), '"' => result.push('"'), '\\' => result.push('\\'),
                    'u' => {
                        let mut code = self.unicode_escape()?;
                        if xtql_step::is_high_surrogate(code) {
                            if self.next() != Some('\\') || self.next() != Some('u') { return Err(self.failure("High surrogate requires a following low surrogate")); }
                            let low = self.unicode_escape()?;
                            code = xtql_step::surrogate_codepoint(code, low).ok_or_else(|| self.failure("Invalid low surrogate"))?;
                        }
                        result.push(char::from_u32(code).ok_or_else(|| self.failure("Unicode escape is not a scalar value"))?);
                    }
                    ch if rtdb_value::decimal_text::decimal_digit(ch).is_some() => {
                        let mut value = edn_digit(ch, 8).ok_or_else(|| self.failure("Invalid octal escape"))?;
                        for _ in 1..3 {
                            let Some(next) = self.peek().filter(|ch| !ch.is_whitespace() && *ch != ',' && !reader_macro(*ch)) else { break };
                            value = value * 8 + edn_digit(next, 8).ok_or_else(|| self.failure("Invalid octal escape"))?;
                            self.next();
                        }
                        let byte = u8::try_from(value).map_err(|_| self.failure("Octal escape must be in the range 0 through 377"))?;
                        result.push(char::from(byte));
                    }
                    _ => return Err(self.failure("Unknown string escape")),
                },
                ch => result.push(ch),
            }
        }
    }

    fn unicode_escape(&mut self) -> Result<u32> {
        let mut code = 0;
        for _ in 0..4 { code = code * 16 + self.next().and_then(|ch| edn_digit(ch, 16)).ok_or_else(|| self.failure("Invalid Unicode escape"))?; }
        Ok(code)
    }
}

fn qualify_map_key(kind: &mut EdnKind, namespace: &str) {
    if let EdnKind::Keyword(name) | EdnKind::Symbol(name) = kind {
        if name == "/" || !name.contains('/') { *name = format!("{namespace}/{name}"); }
        else if let Some(("_", local)) = name.rsplit_once('/') { *name = local.to_owned(); }
    }
}

fn reader_macro(ch: char) -> bool {
    matches!(ch, '(' | ')' | '[' | ']' | '{' | '}' | '"' | ';' | '^' | '\\' | '#')
}

fn edn_digit(ch: char, radix: u32) -> Option<u32> {
    let digit = match ch {
        'Ａ'..='Ｆ' => u32::from(ch) - u32::from('Ａ') + 10,
        'ａ'..='ｆ' => u32::from(ch) - u32::from('ａ') + 10,
        _ => ch.to_digit(16).or_else(|| rtdb_value::decimal_text::decimal_digit(ch).map(u32::from))?,
    };
    xtql_step::edn_radix_digit(digit, radix)
}

fn numeric_token(value: &str) -> bool {
    let value = value.strip_prefix(['+', '-']).unwrap_or(value);
    value.chars().next().and_then(rtdb_value::decimal_text::decimal_digit).is_some()
}

/// The most digits of an exact number. The time to read one grows with the square of its digits.
const MAX_DIGITS: usize = 1024;
const TOO_LONG: &str = "An exact number has at most 1024 digits";

fn parse_number(value: &str) -> std::result::Result<EdnKind, &'static str> {
    if !value.is_ascii() { return Err("Invalid numeric literal"); }
    if let Some(value) = value.strip_suffix('M') {
        if value.len() > MAX_DIGITS { return Err(TOO_LONG); }
        if rtdb_value::decimal_text::decimal_text_scale(value).is_err() { return Err("Invalid decimal literal"); }
        return Ok(EdnKind::Decimal(value.into()));
    }
    if let Some(value) = value.strip_suffix('N') { return Ok(EdnKind::BigInteger(integer_token(value)?.to_string())); }
    match integer_token(value) {
        Ok(parsed) => return Ok(match parsed.to_i64() { Some(value) => EdnKind::Integer(value), None => EdnKind::BigInteger(parsed.to_string()) }),
        Err(TOO_LONG) => return Err(TOO_LONG),
        Err(_) => {}
    }
    if let Some((numerator, denominator)) = value.split_once('/') {
        return parse_ratio(numerator, denominator);
    }
    if value.contains(['.', 'e', 'E']) { return value.parse().map(EdnKind::Float).map_err(|_| "Invalid floating-point literal"); }
    Err("Invalid integer literal")
}

fn parse_ratio(numerator: &str, denominator: &str) -> std::result::Result<EdnKind, &'static str> {
    let unsigned = numerator.strip_prefix(['+', '-']).unwrap_or(numerator);
    if unsigned.is_empty() || denominator.is_empty() || !unsigned.bytes().chain(denominator.bytes()).all(|byte| byte.is_ascii_digit()) {
        return Err("Invalid ratio literal");
    }
    if unsigned.len().max(denominator.len()) > MAX_DIGITS { return Err(TOO_LONG); }
    let numerator = numerator.parse::<BigInt>().map_err(|_| "Invalid ratio numerator")?;
    let denominator = denominator.parse::<BigInt>().map_err(|_| "Invalid ratio denominator")?;
    if denominator.is_zero() { return Err("Ratio denominator is zero"); }
    // The width of each original operand determines the class of an integral ratio.
    let wide = numerator.magnitude().bits() > 63 || denominator.magnitude().bits() > 63;
    let (mut num, mut den) = if denominator < BigInt::from(0) { (-numerator, -denominator) } else { (numerator, denominator) };
    let (mut a, mut b) = (if num < BigInt::from(0) { -&num } else { num.clone() }, den.clone());
    while !b.is_zero() {
        let r = &a % &b;
        a = b;
        b = r;
    }
    if a > BigInt::from(1) {
        num /= &a;
        den /= &a;
    }
    if den == BigInt::from(1) {
        return Ok(match num.to_i64() {
            Some(small) if !wide => EdnKind::Integer(small),
            _ => EdnKind::BigInteger(num.to_string()),
        });
    }
    Ok(EdnKind::Ratio(format!("{num}/{den}")))
}

fn integer_token(value: &str) -> std::result::Result<BigInt, &'static str> {
    let (negative, unsigned) = if let Some(value) = value.strip_prefix('-') { (true, value) } else { (false, value.strip_prefix('+').unwrap_or(value)) };
    let (digits, radix) = if let Some(hex) = unsigned.strip_prefix("0x").or_else(|| unsigned.strip_prefix("0X")) { (hex, 16) }
        else if let Some((radix, digits)) = unsigned.split_once(['r', 'R']) {
            if radix.is_empty() || radix.len() > 2 || radix.starts_with('0') || !radix.bytes().all(|byte| byte.is_ascii_digit()) { return Err("Invalid integer radix"); }
            let radix: u32 = radix.parse().map_err(|_| "Invalid integer radix")?;
            if !(2..=36).contains(&radix) { return Err("Integer radix must be between 2 and 36"); }
            (digits, radix)
        }
        else if let Some(octal) = unsigned.strip_prefix('0').filter(|octal| !octal.is_empty()) { (octal, 8) }
        else { (unsigned, 10) };
    if digits.is_empty() || !digits.chars().all(|ch| ch.is_ascii_alphanumeric() && ch.to_digit(radix).is_some()) { return Err("Invalid integer literal"); }
    if digits.len() > MAX_DIGITS { return Err(TOO_LONG); }
    let parsed = BigInt::parse_bytes(digits.as_bytes(), radix).ok_or("Invalid integer literal")?;
    Ok(if negative { -parsed } else { parsed })
}

fn same_form(left: &Edn, right: &Edn) -> bool {
    match (&left.kind, &right.kind) {
        (EdnKind::Integer(a), EdnKind::BigInteger(b)) | (EdnKind::BigInteger(b), EdnKind::Integer(a)) => b.parse::<i64>().ok() == Some(*a),
        (EdnKind::Decimal(a), EdnKind::Decimal(b)) => a.parse::<bigdecimal::BigDecimal>().ok().zip(b.parse::<bigdecimal::BigDecimal>().ok()).is_some_and(|(a, b)| a == b),
        (EdnKind::List(a) | EdnKind::Vector(a), EdnKind::List(b) | EdnKind::Vector(b)) => a.len() == b.len() && a.iter().zip(b).all(|(a, b)| same_form(a, b)),
        (EdnKind::Set(a), EdnKind::Set(b)) => a.len() == b.len() && a.iter().all(|value| b.iter().any(|other| same_form(value, other))),
        (EdnKind::Map(a), EdnKind::Map(b)) => a.len() == b.len() && a.iter().all(|(key, value)| b.iter().any(|(other_key, other_value)| same_form(key, other_key) && same_form(value, other_value))),
        (EdnKind::Tagged { tag: a, value: av }, EdnKind::Tagged { tag: b, value: bv }) => a == b && same_form(av, bv),
        (a, b) => a == b,
    }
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
}

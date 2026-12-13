//! RTDB's linear-time regular expression dialect over the `regex` crate (Pass H D23, D26, D26r).
//!
//! Supported flags are `i`, `s`, `m`, and `x`; any other flag refuses at bind.
//! Non-linear constructs (backreferences, lookaround, atomic groups, possessive quantifiers) refuse at bind.
//! `ReplacementTemplate` parses PostgreSQL replacement syntax (`\1`..`\9`, `\&`, `\\`; `$` is literal)
//! against the compiled pattern's capture-group count so undefined group references are unrepresentable.

use ::regex::{Captures, Regex, RegexBuilder};
use rtdb_budget::allocation::AllocationScope;
use rtdb_value::error::{Anomaly, Result};

/// Maximum pattern byte length admitted by RTDB.
pub const PATTERN_BYTES: usize = 64 * 1024;

/// Maximum compiled NFA/DFA size budget passed to `regex::RegexBuilder`.
const REGEX_SIZE_LIMIT: usize = 10 * 1024 * 1024;

/// Lower a LIKE pattern with the reference's case-insensitive I class.
pub fn like_pattern(pattern: &str, escape: Option<char>, case_insensitive: bool) -> Option<String> {
    let mut regex = String::from("(?s)\\A");
    let mut chars = pattern.chars();
    while let Some(ch) = chars.next() {
        let literal = if escape == Some(ch) {
            chars.next()?
        } else {
            match ch {
                '%' => { regex.push_str(".*"); continue; }
                '_' => { regex.push('.'); continue; }
                literal => literal,
            }
        };
        if case_insensitive && matches!(literal, 'I' | 'i' | 'İ' | 'ı') {
            regex.push_str("[Iiİı]");
        } else {
            regex.push_str(&::regex::escape(&literal.to_string()));
        }
    }
    regex.push_str("\\z");
    Some(regex)
}

/// Binary LIKE applies the wildcard substitutions to the hexadecimal text.
pub fn binary_like(input: &[u8], pattern: &[u8], allocation: &AllocationScope) -> Result<bool> {
    use rtdb_value::ordered_hex::hex_bytes;

    allocation.reserve(input.len().saturating_mul(2).saturating_add(pattern.len().saturating_mul(8)))?;
    let pattern = hex_bytes(pattern).replace("25", "%").replace("5f", "_");
    let regex = like_pattern(&pattern, None, false).expect("There is no escape character");
    let compiled = RegexBuilder::new(&regex).size_limit(REGEX_SIZE_LIMIT).build()
        .map_err(|error| Anomaly::from_code(crate::errors::REGEX_LIMIT, error.to_string()))?;
    Ok(compiled.is_match(&hex_bytes(input)))
}

/// Typed flags admitted by RTDB regular expressions (`i`, `s`, `m`, `x`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RegexFlags {
    pub case_insensitive: bool,
    pub dot_matches_new_line: bool,
    pub multi_line: bool,
    pub ignore_whitespace: bool,
}

impl RegexFlags {
    /// Parses a flag string containing only `i`, `s`, `m`, `x`; any other character refuses.
    pub fn parse(flags: &str) -> Result<Self> {
        let mut parsed = Self::default();
        for ch in flags.chars() {
            match ch {
                'i' => parsed.case_insensitive = true,
                's' => parsed.dot_matches_new_line = true,
                'm' => parsed.multi_line = true,
                'x' => parsed.ignore_whitespace = true,
                other => {
                    return Err(Anomaly::from_code(crate::errors::INVALID_FLAG, format!("Unsupported regular expression flag '{other}'")));
                }
            }
        }
        Ok(parsed)
    }
}

pub use crate::java_regex::Pattern as QueryPattern;

/// Compiles a Java-compatible query pattern under the query's allocation budget.
pub fn query_pattern(pattern: &str, flags: &str, allocation: &AllocationScope) -> Result<QueryPattern> {
    RegexFlags::parse(flags)?;
    crate::java_regex::compile(pattern, flags, Some(allocation))
}

/// A compiled regular expression in RTDB's linear-time dialect.
#[derive(Clone, Debug)]
pub struct RegexProgram {
    regex: Regex,
    captures_len: usize,
}

impl RegexProgram {
    /// Compiles `pattern` under `flags`, charging estimated scratch to `allocation`.
    pub fn compile(
        pattern: &str,
        flags: &str,
        allocation: Option<&AllocationScope>,
    ) -> Result<Self> {
        if pattern.len() > PATTERN_BYTES {
            return Err(pattern_limit("Pattern exceeds 64 KiB"));
        }
        let parsed_flags = RegexFlags::parse(flags)?;
        if let Some(scope) = allocation {
            let estimate = pattern.len().saturating_mul(64).max(1024);
            scope.reserve(estimate)?;
        }
        if let Some(reason) = detect_unsupported_construct(pattern) {
            return Err(Anomaly::from_code(crate::errors::UNSUPPORTED_CONSTRUCT, format!("Unsupported non-linear regular expression construct: {reason}")));
        }
        let mut builder = RegexBuilder::new(pattern);
        builder
            .case_insensitive(parsed_flags.case_insensitive)
            .dot_matches_new_line(parsed_flags.dot_matches_new_line)
            .multi_line(parsed_flags.multi_line)
            .ignore_whitespace(parsed_flags.ignore_whitespace)
            .size_limit(REGEX_SIZE_LIMIT);
        let regex = builder.build().map_err(|err| match err {
            ::regex::Error::CompiledTooBig(_) => {
                pattern_limit("Compiled regular expression exceeds size limit")
            }
            other => Anomaly::from_code(crate::errors::INVALID_PATTERN, other.to_string()),
        })?;
        let captures_len = regex.captures_len();
        Ok(Self { regex, captures_len })
    }

    /// Number of capture slots including group 0 (the whole match).
    pub fn captures_len(&self) -> usize {
        self.captures_len
    }

    /// Returns `true` if `pattern` matches anywhere in `text`.
    pub fn is_match(&self, text: &str) -> bool {
        self.regex.is_match(text)
    }

    /// Searches `text`, reserving bounded work against `allocation`.
    pub fn search(&self, text: &str, allocation: Option<&AllocationScope>) -> Result<bool> {
        if let Some(scope) = allocation {
            scope.reserve(text.len().min(4096))?;
        }
        Ok(self.regex.is_match(text))
    }

    /// Applies `template` to every non-overlapping match in `text` without invoking `$` expansion.
    pub fn replace_all(
        &self,
        text: &str,
        template: &ReplacementTemplate,
        allocation: Option<&AllocationScope>,
    ) -> Result<String> {
        let mut output = String::with_capacity(text.len());
        let mut last = 0usize;
        for captures in self.regex.captures_iter(text) {
            let whole = captures.get(0).expect("capture group 0 is always present");
            output.push_str(&text[last..whole.start()]);
            template.expand(&captures, &mut output);
            last = whole.end();
            if let Some(scope) = allocation {
                scope.reserve(output.len().saturating_sub(text.len()))?;
            }
        }
        output.push_str(&text[last..]);
        if let Some(scope) = allocation {
            scope.reserve(output.len())?;
        }
        Ok(output)
    }
}

/// One piece of a parsed `REGEXP_REPLACE` replacement template (Pass H D26r).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReplacementPart {
    Literal(String),
    WholeMatch,
    /// Capturing group index in `1..=9`, validated against the pattern's group count at bind.
    Group(u8),
}

/// A parsed `REGEXP_REPLACE` replacement template.
///
/// Uses PostgreSQL replacement references (`\1`..`\9`, `\&`, `\\`); `$` is an ordinary literal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplacementTemplate {
    parts: Vec<ReplacementPart>,
}

impl ReplacementTemplate {
    /// Parses `template` against `captures_len` (which includes group 0).
    /// Any reference `\1`..`\9` whose index is `>= captures_len` refuses at bind.
    pub fn parse(template: &str, captures_len: usize) -> Result<Self> {
        let mut parts = Vec::new();
        let mut literal = String::new();
        let mut chars = template.chars();
        while let Some(ch) = chars.next() {
            if ch != '\\' {
                literal.push(ch);
                continue;
            }
            let Some(next) = chars.next() else {
                return Err(Anomaly::from_code(crate::errors::INVALID_REPLACEMENT, "Replacement template ends with a trailing backslash"));
            };
            match next {
                '\\' => literal.push('\\'),
                '&' => {
                    if !literal.is_empty() {
                        parts.push(ReplacementPart::Literal(std::mem::take(&mut literal)));
                    }
                    parts.push(ReplacementPart::WholeMatch);
                }
                '1'..='9' => {
                    let group = (next as u8) - b'0';
                    if usize::from(group) >= captures_len {
                        return Err(Anomaly::from_code(crate::errors::INVALID_REPLACEMENT, format!("Replacement references undefined capture group \\{group}")));
                    }
                    if !literal.is_empty() {
                        parts.push(ReplacementPart::Literal(std::mem::take(&mut literal)));
                    }
                    parts.push(ReplacementPart::Group(group));
                }
                other => {
                    return Err(Anomaly::from_code(crate::errors::INVALID_REPLACEMENT, format!("Unsupported escape sequence '\\{other}' in replacement template")));
                }
            }
        }
        if !literal.is_empty() {
            parts.push(ReplacementPart::Literal(literal));
        }
        Ok(Self { parts })
    }

    /// Returns the parsed replacement pieces.
    pub fn parts(&self) -> &[ReplacementPart] {
        &self.parts
    }

    /// Expands this template directly against `captures`, never invoking `regex`'s `$` expander.
    pub fn expand(&self, captures: &Captures<'_>, output: &mut String) {
        for part in &self.parts {
            match part {
                ReplacementPart::Literal(text) => output.push_str(text),
                ReplacementPart::WholeMatch => {
                    if let Some(m) = captures.get(0) {
                        output.push_str(m.as_str());
                    }
                }
                ReplacementPart::Group(index) => {
                    if let Some(m) = captures.get(usize::from(*index)) {
                        output.push_str(m.as_str());
                    }
                }
            }
        }
    }
}

/// A compiled `(RegexProgram, ReplacementTemplate)` pair validated together at bind.
#[derive(Clone, Debug)]
pub struct CompiledReplacement {
    program: RegexProgram,
    template: ReplacementTemplate,
}

impl CompiledReplacement {
    pub fn compile(
        pattern: &str,
        replacement: &str,
        flags: &str,
        allocation: Option<&AllocationScope>,
    ) -> Result<Self> {
        let program = RegexProgram::compile(pattern, flags, allocation)?;
        let template = ReplacementTemplate::parse(replacement, program.captures_len())?;
        Ok(Self { program, template })
    }

    /// Compiles a replacement after admitting the optional call arguments.
    pub fn for_call(
        pattern: &str, replacement: &str, tail: &[&rtdb_value::value::Value], allocation: &AllocationScope,
    ) -> Result<crate::java_regex::CompiledReplacement> {
        let flags = match tail {
            [] => "",
            [rtdb_value::value::Value::Utf8(flags)] => flags,
            _ => return Err(Anomaly::from_code(crate::errors::UNSUPPORTED_CALL_OPTION,
                "REGEXP_REPLACE does not support a start position or occurrence")),
        };
        RegexFlags::parse(flags)?;
        crate::java_regex::compile_replacement(pattern, replacement, flags, Some(allocation))
    }

    pub fn replace(&self, text: &str, allocation: Option<&AllocationScope>) -> Result<String> {
        self.program.replace_all(text, &self.template, allocation)
    }
}

pub fn pattern_limit(message: impl Into<String>) -> Anomaly {
    Anomaly::from_code(crate::errors::PATTERN_LIMIT, message)
}

fn detect_unsupported_construct(pattern: &str) -> Option<&'static str> {
    let bytes = pattern.as_bytes();
    let mut i = 0usize;
    let mut in_class = false;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'\\' {
            if let Some(&next) = bytes.get(i + 1) {
                if !in_class && (b'1'..=b'9').contains(&next) {
                    return Some("backreference");
                }
                if !in_class && next == b'k' && bytes.get(i + 2) == Some(&b'<') {
                    return Some("named backreference");
                }
                i += 2;
                continue;
            }
            break;
        }
        if b == b'[' && !in_class {
            in_class = true;
            i += 1;
            continue;
        }
        if b == b']' && in_class {
            in_class = false;
            i += 1;
            continue;
        }
        if !in_class {
            if b == b'(' && bytes.get(i + 1) == Some(&b'?') {
                match (bytes.get(i + 2), bytes.get(i + 3)) {
                    (Some(b'=' | b'!'), _) => return Some("lookahead"),
                    (Some(b'<'), Some(b'=' | b'!')) => return Some("lookbehind"),
                    (Some(b'>'), _) => return Some("atomic group"),
                    _ => {}
                }
            }
            if matches!(b, b'*' | b'+' | b'?' | b'}') && bytes.get(i + 1) == Some(&b'+') {
                return Some("possessive quantifier");
            }
        }
        i += 1;
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn flags_accept_ismx_and_refuse_unknown_flags() {
        let flags = RegexFlags::parse("ismx").unwrap();
        assert!(flags.case_insensitive);
        assert!(flags.dot_matches_new_line);
        assert!(flags.multi_line);
        assert!(flags.ignore_whitespace);

        for bad in ["g", "u", "d", "U", "ig"] {
            let err = RegexFlags::parse(bad).unwrap_err();
            assert_eq!(err.code.name, "rtdb.regex/invalid-flag", "{bad}");
        }
    }

    #[test]
    fn non_linear_constructs_refuse_at_bind() {
        for pattern in [
            r"(a)\1",
            r"(?=a)",
            r"(?!a)",
            r"(?<=a)",
            r"(?<!a)",
            r"(?>a+)",
            r"a++",
            r"a*+",
            r"a?+",
            r"a{1,2}+",
        ] {
            let err = RegexProgram::compile(pattern, "", None).unwrap_err();
            assert_eq!(err.code.name, "rtdb.regex/unsupported-construct", "{pattern}");
        }
    }

    #[test]
    fn replacement_template_uses_postgres_references_and_treats_dollar_literally() {
        let compiled =
            CompiledReplacement::compile(r"([a-z]+)-([0-9]+)", r"$\1/$1/\&/\\\2", "", None)
                .unwrap();
        assert_eq!(
            compiled.replace("foo-42 bar-7", None).unwrap(),
            r"$foo/$1/foo-42/\42 $bar/$1/bar-7/\7"
        );

        let err = CompiledReplacement::compile(r"(a)", r"\2", "", None).unwrap_err();
        assert_eq!(err.code.name, "rtdb.regex/undefined-group");

        assert_eq!(
            CompiledReplacement::compile(r"a", r"\", "", None).unwrap_err().code.name,
            "rtdb.regex/invalid-replacement"
        );
        assert_eq!(
            CompiledReplacement::compile(r"a", r"\x", "", None).unwrap_err().code.name,
            "rtdb.regex/invalid-replacement"
        );

        let named = CompiledReplacement::compile(r"(?P<word>[a-z]+)", r"[\1]", "", None).unwrap();
        assert_eq!(named.replace("hi", None).unwrap(), "[hi]");
    }
}

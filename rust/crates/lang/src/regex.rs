//! RTDB regular expressions over UTF-8 text.

use std::sync::Arc;

use ::regex::{Regex, RegexBuilder};
use regex_syntax::ast::{ErrorKind, parse::ParserBuilder};
use rtdb_budget::{
    allocation::{AllocationScope, checked_add, checked_mul},
    credit::{FundedVec, try_push},
    memory::MemoryReservation,
};
use rtdb_value::{
    error::{Anomaly, Result},
    value::Value,
};

use crate::errors::{INVALID_PATTERN, INVALID_REPLACEMENT, PATTERN_LIMIT, UNSUPPORTED_CONSTRUCT};

/// Maximum pattern byte length admitted by RTDB.
pub const PATTERN_BYTES: usize = 64 * 1024;

const REGEX_SIZE_LIMIT: usize = 10 * 1024 * 1024;
const QUERY_NFA_LIMIT: usize = 256 * 1024;
const QUERY_DFA_LIMIT: usize = 64 * 1024;
const QUERY_NEST_LIMIT: u32 = 128;
const QUERY_PROGRAM_BYTES: usize = 2 * (QUERY_NFA_LIMIT + QUERY_DFA_LIMIT);
const REPLACEMENT_BASE_WORK_BYTES: usize = 64 * 1024 * 1024;
const REPLACEMENT_WORK_PER_INPUT_BYTE: usize = 128;

/// Lower a LIKE pattern with the reference's case-insensitive I class.
pub fn like_pattern(pattern: &str, escape: Option<char>, case_insensitive: bool) -> Option<String> {
    let mut regex = String::from("(?s)\\A");
    let mut chars = pattern.chars();
    while let Some(ch) = chars.next() {
        let literal = if escape == Some(ch) {
            chars.next()?
        } else {
            match ch {
                '%' => {
                    regex.push_str(".*");
                    continue;
                }
                '_' => {
                    regex.push('.');
                    continue;
                }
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

/// SQL LIKE over BINARY: `%` is any number of bytes, `_` is one byte, and every other byte is itself.
pub fn bytes_like(input: &[u8], pattern: &[u8]) -> bool {
    let (mut at, mut next) = (0, 0);
    // The last `%`: where its bytes end so far, and the pattern after it.
    let mut open: Option<(usize, usize)> = None;
    while let Some(byte) = input.get(at) {
        match pattern.get(next) {
            Some(b'%') => {
                next += 1;
                open = Some((at, next));
            }
            Some(wanted) if *wanted == b'_' || wanted == byte => {
                at += 1;
                next += 1;
            }
            _ => {
                let Some((end, after)) = open else { return false };
                at = end + 1;
                next = after;
                open = Some((at, after));
            }
        }
    }
    pattern.iter().skip(next).all(|byte| *byte == b'%')
}

/// XTQL `like` over BINARY applies the wildcard substitutions to the hexadecimal text.
pub fn binary_like(input: &[u8], pattern: &[u8], allocation: &AllocationScope) -> Result<bool> {
    use rtdb_value::ordered_hex::hex_bytes;

    allocation.reserve(
        input
            .len()
            .saturating_mul(2)
            .saturating_add(pattern.len().saturating_mul(8)),
    )?;
    let pattern = hex_bytes(pattern).replace("25", "%").replace("5f", "_");
    let regex = like_pattern(&pattern, None, false)
        .ok_or_else(|| Anomaly::from_code(INVALID_PATTERN, "Invalid LIKE pattern"))?;
    let compiled = RegexBuilder::new(&regex)
        .size_limit(REGEX_SIZE_LIMIT)
        .build()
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
                    return Err(Anomaly::from_code(
                        crate::errors::INVALID_FLAG,
                        format!("Unsupported regular expression flag '{other}'"),
                    ));
                }
            }
        }
        Ok(parsed)
    }
}

/// A compiled Rust regular expression with a lease for its program and cache.
#[derive(Debug)]
pub struct RegexProgram {
    regex: Regex,
    _reservation: Arc<MemoryReservation>,
}

impl RegexProgram {
    pub fn compile(pattern: &str, flags: &str, allocation: &AllocationScope) -> Result<Self> {
        let flags = RegexFlags::parse(flags)?;
        if pattern.len() > PATTERN_BYTES {
            return Err(pattern_limit("Pattern exceeds 64 KiB"));
        }

        let mut reservation = allocation.memory_budget().reserve(QUERY_PROGRAM_BYTES)?;
        let scratch = allocation.scratch();
        scratch.reserve(pattern.len() * 64)?;
        let regex = RegexBuilder::new(pattern)
            .case_insensitive(flags.case_insensitive)
            .dot_matches_new_line(flags.dot_matches_new_line)
            .multi_line(flags.multi_line)
            .ignore_whitespace(flags.ignore_whitespace)
            .nest_limit(QUERY_NEST_LIMIT)
            .size_limit(QUERY_NFA_LIMIT)
            .dfa_size_limit(QUERY_DFA_LIMIT)
            .build()
            .map_err(|error| compile_error(pattern, flags, error))?;

        // The PikeVM fallback lazily allocates two tables of capture offsets per NFA state.
        let capture_cache = checked_mul(2 * QUERY_NFA_LIMIT, regex.captures_len())?;
        Arc::get_mut(&mut reservation)
            .ok_or_else(|| pattern_limit("A regex reservation is already shared"))?
            .grow_to(checked_add(QUERY_PROGRAM_BYTES, capture_cache)?)?;
        Ok(Self {
            regex,
            _reservation: reservation,
        })
    }

    pub fn is_match(&self, text: &str) -> bool {
        self.regex.is_match(text)
    }
}

fn compile_error(pattern: &str, flags: RegexFlags, error: ::regex::Error) -> Anomaly {
    if matches!(error, ::regex::Error::CompiledTooBig(_)) {
        return pattern_limit("Compiled regular expression exceeds size limit");
    }
    // RegexBuilder exposes syntax diagnostics as strings. Inspect the typed syntax error
    // to select RTDB's refusal code without coupling it to the diagnostic wording.
    let parsed = ParserBuilder::new()
        .ignore_whitespace(flags.ignore_whitespace)
        .nest_limit(QUERY_NEST_LIMIT)
        .build()
        .parse(pattern);
    let code = match parsed.as_ref().err().map(|error| error.kind()) {
        Some(ErrorKind::UnsupportedBackreference | ErrorKind::UnsupportedLookAround) => {
            UNSUPPORTED_CONSTRUCT
        }
        Some(ErrorKind::NestLimitExceeded(_)) => PATTERN_LIMIT,
        _ => INVALID_PATTERN,
    };
    Anomaly::from_code(code, error.to_string())
}

/// A compiled pattern and the replacement metadata supplied by the call.
#[derive(Debug)]
pub struct CompiledReplacement<'a> {
    program: RegexProgram,
    replacement: &'a str,
}

impl<'a> CompiledReplacement<'a> {
    pub fn for_call(
        pattern: &str,
        replacement: &'a str,
        tail: &[&Value],
        allocation: &AllocationScope,
    ) -> Result<Self> {
        let flags = match tail {
            [] => "",
            [Value::Utf8(flags)] => flags,
            _ => {
                return Err(Anomaly::from_code(
                    crate::errors::UNSUPPORTED_CALL_OPTION,
                    "REGEXP_REPLACE does not support a start position or occurrence",
                ));
            }
        };
        let program = RegexProgram::compile(pattern, flags, allocation)?;
        Ok(Self {
            program,
            replacement,
        })
    }

    #[allow(clippy::indexing_slicing, reason = "Every offset is the start or end of a match in `text`, taken in search order, or its length.")]
    pub fn replace(&self, text: &str, allocation: &AllocationScope) -> Result<String> {
        let regex = &self.program.regex;
        let scratch = allocation.scratch();
        scratch.reserve(checked_mul(
            regex.captures_len(),
            2 * size_of::<Option<usize>>(),
        )?)?;
        let mut captures = regex.capture_locations();
        let mut output = String::new();
        let mut parts = None;
        let mut last = None;
        let mut start = 0;
        // A single search is linear, but repeated searches can rescan the remaining suffix.
        // Bound cumulative search length by a linear function of the input length.
        let mut remaining_work = REPLACEMENT_BASE_WORK_BYTES
            .saturating_add(text.len().saturating_mul(REPLACEMENT_WORK_PER_INPUT_BYTE));
        while start <= text.len() {
            remaining_work = remaining_work
                .checked_sub(text.len() - start + 1)
                .ok_or_else(|| pattern_limit("REGEXP_REPLACE exceeds its search work limit"))?;
            let Some(found) = regex.captures_read_at(&mut captures, text, start) else {
                break;
            };
            start = found.end();
            if found.is_empty() {
                start += text[start..].chars().next().map_or(1, char::len_utf8);
                if last == Some(found.end()) {
                    // Rust's UTF-8 iterator skips empty matches adjacent to the previous match.
                    continue;
                }
            }

            // Template errors are observable only when the pattern matches.
            let parts = match &parts {
                Some(parts) => parts,
                None => parts.insert(replacement_parts(self.replacement, regex, &scratch)?),
            };
            append(
                &mut output,
                &text[last.unwrap_or(0)..found.start()],
                allocation,
            )?;
            for part in parts {
                let piece = match part {
                    ReplacementPart::Literal(literal) => literal,
                    ReplacementPart::Group(group) => {
                        captures.get(*group).map_or("", |(a, b)| &text[a..b])
                    }
                };
                append(&mut output, piece, allocation)?;
            }
            last = Some(found.end());
        }
        append(&mut output, &text[last.unwrap_or(0)..], allocation)?;
        Ok(output)
    }
}

enum ReplacementPart<'a> {
    Literal(&'a str),
    Group(usize),
}

fn replacement_parts<'a>(
    mut template: &'a str,
    regex: &Regex,
    scratch: &AllocationScope,
) -> Result<FundedVec<ReplacementPart<'a>>> {
    let mut parts = FundedVec::new_in(scratch.allocator());
    while !template.is_empty() {
        let boundary = template.find(['$', '\\']).unwrap_or(template.len());
        if boundary != 0 {
            let (literal, tail) = template.split_at(boundary);
            try_push(&mut parts, ReplacementPart::Literal(literal))?;
            template = tail;
            continue;
        }
        let (prefix, rest) = template.split_at(1);
        let numeric = rest.starts_with(|ch: char| ch.is_ascii_digit());
        if numeric {
            let count = regex.captures_len();
            let digits = rest.bytes().take_while(u8::is_ascii_digit);
            let mut group = 0;
            let mut consumed = 0;
            for digit in digits {
                let next = group * 10 + usize::from(digit - b'0');
                if next >= count {
                    if consumed == 0 {
                        return Err(invalid_replacement(format!(
                            "Replacement references undefined capture group {next}"
                        )));
                    }
                    break;
                }
                group = next;
                consumed += 1;
            }
            try_push(&mut parts, ReplacementPart::Group(group))?;
            template = rest.split_at(consumed).1;
        } else if prefix == "\\" {
            let Some(ch) = rest.chars().next() else {
                return Err(invalid_replacement(
                    "Replacement template ends with a trailing backslash",
                ));
            };
            let (literal, tail) = rest.split_at(ch.len_utf8());
            try_push(&mut parts, ReplacementPart::Literal(literal))?;
            template = tail;
        } else if let Some((name, tail)) =
            rest.strip_prefix('{').and_then(|rest| rest.split_once('}'))
        {
            let group = regex
                .capture_names()
                .position(|candidate| candidate == Some(name))
                .ok_or_else(|| {
                    invalid_replacement(format!(
                        "Replacement references undefined capture group {name:?}"
                    ))
                })?;
            try_push(&mut parts, ReplacementPart::Group(group))?;
            template = tail;
        } else {
            return Err(invalid_replacement(
                "Expected a capture reference after '$' in replacement template",
            ));
        }
    }
    Ok(parts)
}

fn append(output: &mut String, text: &str, allocation: &AllocationScope) -> Result<()> {
    let len = checked_add(output.len(), text.len())?;
    if len > output.capacity() {
        let capacity = len.max(output.capacity().saturating_mul(2));
        allocation.reserve(capacity - output.capacity())?;
        output.reserve_exact(capacity - output.len());
    }
    output.push_str(text);
    Ok(())
}

fn invalid_replacement(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(INVALID_REPLACEMENT, message)
}

fn pattern_limit(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(PATTERN_LIMIT, message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_value::error::{BusyKind, Kind};

    #[test]
    fn a_binary_pattern_matches_what_its_definition_matches() {
        fn defined(input: &[u8], pattern: &[u8]) -> bool {
            match pattern.split_first() {
                None => input.is_empty(),
                Some((b'%', rest)) => (0..=input.len()).any(|taken| defined(&input[taken..], rest)),
                Some((wanted, rest)) => input.split_first().is_some_and(|(byte, tail)| (*wanted == b'_' || wanted == byte) && defined(tail, rest)),
            }
        }
        fn words(alphabet: &[u8], longest: usize) -> Vec<Vec<u8>> {
            let mut all = vec![Vec::new()];
            let mut last = all.clone();
            for _ in 0..longest {
                last = last.iter().flat_map(|word| alphabet.iter().map(move |byte| [word.as_slice(), &[*byte]].concat())).collect();
                all.extend(last.iter().cloned());
            }
            all
        }
        let inputs = words(&[0, b'%'], 5);
        for pattern in words(&[0, b'%', b'_'], 5) {
            for input in &inputs {
                assert_eq!(bytes_like(input, &pattern), defined(input, &pattern), "{input:?} {pattern:?}");
            }
        }
    }

    #[test]
    fn query_patterns_apply_flags_and_admit_compilation() {
        let scope = AllocationScope::new(&MemoryBudget::new(1 << 22)).unwrap();
        let program = RegexProgram::compile("^ a . b $", "ismx", &scope).unwrap();
        assert!(program.is_match("ignored\nA\nb\nignored"));
        assert!(!program.is_match("a\\nb"));
        assert_eq!(
            RegexProgram::compile("a", "g", &scope).unwrap_err().code,
            crate::errors::INVALID_FLAG
        );
        assert_eq!(
            RegexProgram::compile(&"a".repeat(PATTERN_BYTES + 1), "", &scope)
                .unwrap_err()
                .code,
            PATTERN_LIMIT
        );
        assert_eq!(
            RegexProgram::compile(r"\w{100000}", "", &scope)
                .unwrap_err()
                .code,
            PATTERN_LIMIT
        );

        let memory = MemoryBudget::new(1 << 20);
        let tight = AllocationScope::new(&memory).unwrap();
        let error = RegexProgram::compile("(a)", "", &tight).unwrap_err();
        assert!(error.is(&Kind::Busy(BusyKind::ResourceExhausted)));
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn replacement_keeps_rust_match_priority_and_accounts_for_output() {
        let scope = AllocationScope::new(&MemoryBudget::new(1 << 22)).unwrap();
        let replacement = CompiledReplacement::for_call("a.*z|a+", "[$0]", &[], &scope).unwrap();
        assert_eq!(
            replacement.replace("aa azaa", &scope).unwrap(),
            "[aa az][aa]"
        );

        let expansion = "x".repeat(8192);
        let replacement = CompiledReplacement::for_call(".", &expansion, &[], &scope).unwrap();
        let memory = MemoryBudget::new(1 << 20);
        let allocation = AllocationScope::new(&memory).unwrap();
        let error = replacement
            .replace(&"a".repeat(256), &allocation)
            .unwrap_err();
        assert!(error.is(&Kind::Busy(BusyKind::ResourceExhausted)));
        drop(allocation);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn replacement_bounds_cumulative_search_work() {
        let scope = AllocationScope::new(&MemoryBudget::new(1 << 22)).unwrap();
        let replacement = CompiledReplacement::for_call("a.*z|a", "x", &[], &scope).unwrap();
        let error = replacement
            .replace(&"a".repeat(12_000), &scope)
            .unwrap_err();
        assert_eq!(error.code, PATTERN_LIMIT);
    }
}

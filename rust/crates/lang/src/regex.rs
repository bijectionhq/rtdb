//! RTDB regular expressions over UTF-8 text.

use std::sync::Arc;

use ::regex::{CaptureLocations, Regex, RegexBuilder};
use regex_syntax::ast::{ErrorKind, parse::ParserBuilder};
use rtdb_budget::{
    allocation::{AllocationScope, checked_add, checked_mul},
    credit::{FundedVec, try_push},
    memory::MemoryReservation,
};
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::value::Value};

use crate::errors::{INVALID_PATTERN, INVALID_REPLACEMENT, PATTERN_LIMIT, UNSUPPORTED_CONSTRUCT};
use crate::regex_step::unmatched_start;
use crate::regex_work::{
    Reference, SyntaxFault, charge_search, compile_plan, hex_place, literal_prefix, next_match, reference,
    replacement_flags, search_budget, syntax_code,
};

pub use crate::regex_step::bytes_like;
pub use crate::regex_work::PATTERN_BYTES;

const QUERY_NEST_LIMIT: u32 = 128;

/// XTQL `like` over BINARY applies the wildcard substitutions to the hexadecimal text.
pub fn binary_like(input: &[u8], pattern: &[u8], allocation: &AllocationScope) -> Result<bool> {
    use rtdb_storage_encoding::ordered_hex::hex_bytes;

    allocation.reserve(crate::regex_work::binary_like_bytes(input.len(), pattern.len()))?;
    let hex = hex_bytes(pattern);
    let pattern = hex_pattern(&hex);
    let mut patterns = crate::like::LikePatterns::new(None, false, allocation);
    let program = patterns.compiled(&pattern)?
        .ok_or_else(|| Anomaly::from_code(INVALID_PATTERN, "Invalid LIKE pattern"))?;
    Ok(program.is_match(&hex_bytes(input)))
}

pub use crate::regex_work::RegexFlags;

impl RegexFlags {
    /// Parses a flag string containing only `i`, `s`, `m`, `x`; any other character refuses.
    pub fn parse(flags: &str) -> Result<Self> {
        let mut parsed = Self::default();
        for ch in flags.chars() {
            parsed = parsed.with_flag(ch).ok_or_else(|| Anomaly::from_code(
                crate::errors::INVALID_FLAG,
                format!("Unsupported regular expression flag '{ch}'"),
            ))?;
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
        let plan = compile_plan(pattern.len())
            .ok_or_else(|| pattern_limit("Pattern exceeds 64 KiB"))?;

        let mut reservation = allocation.memory_budget().reserve(plan.program)?;
        let scratch = allocation.scratch();
        scratch.reserve(plan.scratch)?;
        let regex = RegexBuilder::new(pattern)
            .case_insensitive(flags.case_insensitive)
            .dot_matches_new_line(flags.dot_matches_new_line)
            .multi_line(flags.multi_line)
            .ignore_whitespace(flags.ignore_whitespace)
            .nest_limit(QUERY_NEST_LIMIT)
            .size_limit(plan.nfa)
            .dfa_size_limit(plan.dfa)
            .build()
            .map_err(|error| compile_error(pattern, flags, error))?;

        // The PikeVM fallback lazily allocates two tables of capture offsets per NFA state.
        let capture_cache = checked_mul(plan.per_capture, regex.captures_len())?;
        Arc::get_mut(&mut reservation)
            .ok_or_else(|| pattern_limit("A regex reservation is already shared"))?
            .cover(checked_add(plan.program, capture_cache)?)?;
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
    let fault = syntax_fault(pattern, flags);
    let code = syntax_code(fault, UNSUPPORTED_CONSTRUCT, PATTERN_LIMIT, INVALID_PATTERN);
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
        let first = match tail.first() {
            Some(Value::Utf8(flags)) => Some(flags.as_str()),
            _ => None,
        };
        let flags = replacement_flags(tail.len(), first, "").ok_or_else(|| Anomaly::from_code(
            crate::errors::UNSUPPORTED_CALL_OPTION,
            "REGEXP_REPLACE does not support a start position or occurrence",
        ))?;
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
            size_of::<[Option<usize>; 2]>(),
        )?)?;
        let mut captures = regex.capture_locations();
        let mut output = String::new();
        let mut parts = None;
        let mut last = None;
        let mut resume = Some(0);
        // A single search is linear, but repeated searches can rescan the remaining suffix.
        // Bound cumulative search length by a linear function of the input length.
        let mut remaining_work = search_budget(text.len());
        while let Some(found) = next_capture(regex, &mut captures, text, resume, &mut remaining_work)? {
            let (next, emit) = after_match(text, &found, last);
            resume = next;
            if !emit { continue; }

            let parts = lazy_parts(&mut parts, self.replacement, regex, &scratch)?;
            let prefix = unmatched(text, unmatched_start(last), found.start())?;
            append(&mut output, prefix, allocation)?;
            append_parts(&mut output, text, parts, &captures, allocation)?;
            last = Some(found.end());
        }
        append(&mut output, unmatched(text, unmatched_start(last), text.len())?, allocation)?;
        Ok(output)
    }
}

fn after_match(text: &str, found: &::regex::Match<'_>, last: Option<usize>) -> (Option<usize>, bool) {
    let width = found.is_empty().then(|| text.split_at(found.end()).1.chars().next().map_or(0, char::len_utf8));
    next_match(found.end(), width, last)
}

enum ReplacementPart<'a> {
    Literal(&'a str),
    Group(usize),
}

#[allow(clippy::indexing_slicing, reason = "The search reports UTF-8 boundaries in this text and an absent group uses 0..0.")]
fn append_parts(
    output: &mut String, text: &str, parts: &[ReplacementPart<'_>], captures: &CaptureLocations, allocation: &AllocationScope,
) -> Result<()> {
    for part in parts {
        let piece = match part {
            ReplacementPart::Literal(literal) => *literal,
            ReplacementPart::Group(group) => {
                let (start, end) = crate::regex_step::capture_span_step(captures.get(*group));
                &text[start..end]
            }
        };
        append(output, piece, allocation)?;
    }
    Ok(())
}

fn replacement_parts<'a>(
    mut template: &'a str,
    regex: &Regex,
    scratch: &AllocationScope,
) -> Result<FundedVec<ReplacementPart<'a>>> {
    let mut parts = FundedVec::new_in(scratch.allocator());
    while !template.is_empty() {
        let boundary = literal_prefix(template.as_bytes());
        if boundary != 0 {
            let (literal, tail) = template.split_at(boundary);
            try_push(&mut parts, ReplacementPart::Literal(literal))?;
            template = tail;
            continue;
        }
        let (prefix, rest) = template.split_at(1);
        let token = reference(prefix == "\\", rest.as_bytes(), regex.captures_len());
        let (part, tail) = reference_part(token, rest, regex)?;
        try_push(&mut parts, part)?;
        template = tail;
    }
    Ok(parts)
}

fn reference_part<'a>(token: Reference, rest: &'a str, regex: &Regex) -> Result<(ReplacementPart<'a>, &'a str)> {
    match token {
        Reference::Number(group, consumed) => Ok((ReplacementPart::Group(group), rest.split_at(consumed).1)),
        Reference::Undefined(next) => Err(invalid_replacement(format!(
            "Replacement references undefined capture group {next}"
        ))),
        Reference::Escape => escape_part(rest),
        Reference::Name(end) => named_part(rest, end, regex),
        Reference::Missing => Err(invalid_replacement("Expected a capture reference after '$' in replacement template")),
    }
}

fn append(output: &mut String, text: &str, allocation: &AllocationScope) -> Result<()> {
    let len = checked_add(output.len(), text.len())?;
    let capacity = crate::regex_work::replacement_capacity(output.capacity(), len);
    if capacity > output.capacity() {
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
    fn hex_wildcards_can_span_bytes_and_percent_takes_priority() {
        let scope = AllocationScope::new(&MemoryBudget::new(1 << 20)).unwrap();
        assert!(binary_like(&[0xab], &[0xa2, 0x5b], &scope).unwrap());
        assert!(binary_like(&[0xf0], &[0x25, 0xf0], &scope).unwrap());
        assert!(!binary_like(&[0x20], &[0x25, 0xf0], &scope).unwrap());
        assert!(binary_like(&[0x12], &[0x5f, 0x5f], &scope).unwrap());
        assert!(!binary_like(&[0x12], &[0x5f], &scope).unwrap());
    }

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
        assert_eq!(RegexFlags::parse("").unwrap(), RegexFlags {
            case_insensitive: false, dot_matches_new_line: false, multi_line: false, ignore_whitespace: false,
        });
        assert_eq!(RegexFlags::parse("imimi").unwrap(), RegexFlags {
            case_insensitive: true, dot_matches_new_line: false, multi_line: true, ignore_whitespace: false,
        });
        assert_eq!(RegexFlags::parse("ixé").unwrap_err().code, crate::errors::INVALID_FLAG);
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
    fn syntax_refusals_distinguish_unsupported_features_and_nesting() {
        let scope = AllocationScope::new(&MemoryBudget::new(1 << 22)).unwrap();
        for pattern in [r"(x)\1", "(?=x)"] {
            assert_eq!(RegexProgram::compile(pattern, "", &scope).unwrap_err().code, UNSUPPORTED_CONSTRUCT);
        }
        assert_eq!(RegexProgram::compile("(", "", &scope).unwrap_err().code, INVALID_PATTERN);
        let nested = format!("{}x{}", "(".repeat(129), ")".repeat(129));
        assert_eq!(RegexProgram::compile(&nested, "", &scope).unwrap_err().code, PATTERN_LIMIT);
    }

    #[test]
    fn replacement_resolves_groups_and_escapes_only_after_a_match() {
        let scope = AllocationScope::new(&MemoryBudget::new(1 << 24)).unwrap();
        let template = r"X${letter}-$12-\1-\🦀";
        let named = CompiledReplacement::for_call("(?P<letter>a)", template, &[], &scope).unwrap();
        assert_eq!(named.replace("ba", &scope).unwrap(), "bXa-a2-a-🦀");
        for invalid in [r"${missing}", r"${open", "$9", "\\"] {
            let replacement = CompiledReplacement::for_call("a", invalid, &[], &scope).unwrap();
            assert_eq!(replacement.replace("b", &scope).unwrap(), "b");
            assert_eq!(replacement.replace("a", &scope).unwrap_err().code, INVALID_REPLACEMENT);
        }
    }

    #[test]
    fn replacement_keeps_rust_match_priority_and_accounts_for_output() {
        let scope = AllocationScope::new(&MemoryBudget::new(1 << 22)).unwrap();
        let replacement = CompiledReplacement::for_call("a.*z|a+", "[$0]", &[], &scope).unwrap();
        assert_eq!(
            replacement.replace("aa azaa", &scope).unwrap(),
            "[aa az][aa]"
        );

        let empty = CompiledReplacement::for_call("", "|", &[], &scope).unwrap();
        assert_eq!(empty.replace("é🦀", &scope).unwrap(), "|é|🦀|");
        assert_eq!(empty.replace("", &scope).unwrap(), "|");
        let adjacent = CompiledReplacement::for_call("a|", "|", &[], &scope).unwrap();
        assert_eq!(adjacent.replace("aé", &scope).unwrap(), "|é|");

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
        assert_eq!(replacement.replace("aba", &scope).unwrap(), "xbx");
    }
}

fn hex_pattern(hex: &str) -> String {
    let mut pattern = String::with_capacity(hex.len());
    let mut digits = hex.chars().peekable();
    while let Some(first) = digits.next() {
        let (place, paired) = hex_place(first, digits.peek().copied());
        pattern.push(place);
        if paired { let _ = digits.next(); }
    }
    pattern
}

fn syntax_fault(pattern: &str, flags: RegexFlags) -> SyntaxFault {
    // RegexBuilder exposes syntax diagnostics as strings. Inspect the typed syntax error
    // to select RTDB's refusal code without coupling it to the diagnostic wording.
    let parsed = ParserBuilder::new()
        .ignore_whitespace(flags.ignore_whitespace)
        .nest_limit(QUERY_NEST_LIMIT)
        .build()
        .parse(pattern);
    match parsed.as_ref().err().map(|error| error.kind()) {
        Some(ErrorKind::UnsupportedBackreference) => SyntaxFault::Backreference,
        Some(ErrorKind::UnsupportedLookAround) => SyntaxFault::LookAround,
        Some(ErrorKind::NestLimitExceeded(_)) => SyntaxFault::NestLimit,
        _ => SyntaxFault::Other,
    }
}

fn escape_part(rest: &str) -> Result<(ReplacementPart<'_>, &str)> {
    let ch = rest.chars().next().ok_or_else(|| invalid_replacement(
        "Replacement template ends with a trailing backslash",
    ))?;
    let (literal, tail) = rest.split_at(ch.len_utf8());
    Ok((ReplacementPart::Literal(literal), tail))
}

fn named_part<'a>(rest: &'a str, end: usize, regex: &Regex) -> Result<(ReplacementPart<'a>, &'a str)> {
    let (before_close, from_close) = rest.split_at(end);
    let name = before_close.split_at(1).1;
    let group = regex.capture_names()
        .position(|candidate| candidate == Some(name))
        .ok_or_else(|| invalid_replacement(format!(
            "Replacement references undefined capture group {name:?}"
        )))?;
    Ok((ReplacementPart::Group(group), from_close.split_at(1).1))
}

fn unmatched(text: &str, start: usize, end: usize) -> Result<&str> {
    text.get(start..end).ok_or_else(|| invalid_replacement("Invalid match boundary"))
}

// Template errors are observable only when the pattern matches.
fn lazy_parts<'a, 'b>(parts: &'b mut Option<FundedVec<ReplacementPart<'a>>>, template: &'a str, regex: &Regex, scratch: &AllocationScope) -> Result<&'b [ReplacementPart<'a>]> {
    match parts {
        Some(ready) => Ok(ready),
        None => Ok(parts.insert(replacement_parts(template, regex, scratch)?)),
    }
}

fn next_capture<'a>(
    regex: &Regex, captures: &mut CaptureLocations, text: &'a str, resume: Option<usize>, remaining: &mut usize,
) -> Result<Option<::regex::Match<'a>>> {
    let Some(start) = resume else { return Ok(None); };
    *remaining = charge_search(*remaining, text.len(), start)
        .ok_or_else(|| pattern_limit("REGEXP_REPLACE exceeds its search work limit"))?;
    Ok(regex.captures_read_at(captures, text, start))
}

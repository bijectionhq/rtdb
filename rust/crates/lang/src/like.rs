//! `LIKE` and `ILIKE` over text.
//!
//! A pattern is a run of places between each two `%`. The first run stands at the start of the text and the last at its end. Each
//! run between them is taken at the first place where it fits (`like_runs`, which proves that this decides). So a match takes
//! no memory, and a compiled pattern takes a multiple of its length.

use std::sync::Arc;

use regex_syntax::hir::{ClassUnicode, ClassUnicodeRange};
use rtdb_budget::{allocation::{AllocationScope, checked_add}, memory::MemoryReservation};
use rtdb_value::error::Result;

use crate::like_runs::{Place, Token, finish_runs, first_run, strip_places, token};
use crate::like_step::{CaseMode, case_mode, compile_needed, needs_class, retained_size, run_flags};

/// A compiled `LIKE` pattern.
#[derive(Clone, Debug)]
pub struct LikeProgram {
    first: Run,
    /// The runs after the first `%`, or `None` where the pattern has none.
    after: Option<(Vec<Run>, Run)>,
    retained: usize,
}

#[derive(Clone, Debug)]
enum Run {
    Exact(String),
    Places(Vec<Place>),
}

impl LikeProgram {
    /// `None` where the pattern ends with an escape character that escapes nothing.
    pub fn new(pattern: &str, escape: Option<char>, case_insensitive: bool) -> Option<Self> {
        let mut runs = Vec::new();
        let mut places = Vec::new();
        let mut chars = pattern.chars();
        while let Some(ch) = chars.next() {
            let (first, empty) = run_flags(runs.len(), places.len());
            let action = token(ch, escape, first, empty);
            append_token(action, ch, &mut chars, case_insensitive, &mut runs, &mut places)?;
        }
        let (first, after) = finish_runs(runs, Run::of(places));
        Some(Self { first, after, retained: retained_size(pattern.len()) })
    }

    pub fn retained_bytes(&self) -> usize { self.retained }

    pub fn is_match(&self, text: &str) -> bool {
        let after = self.after.as_ref().map(|(middle, last)| (middle.as_slice(), last));
        crate::like_runs::like(text, &self.first, after, Run::strip_start, Run::strip_end, Run::strip_through, str::is_empty)
    }
}

impl Run {
    fn of(places: Vec<Place>) -> Self {
        let exact: Option<String> = places.iter().map(Place::literal).collect();
        exact.map_or(Self::Places(places), Self::Exact)
    }

    /// `text` after the run at its start.
    fn strip_start<'a>(&self, text: &'a str) -> Option<&'a str> {
        match self {
            Self::Exact(run) => text.strip_prefix(run.as_str()),
            Self::Places(places) => strip_places(places, text, false, |rest| {
                let mut chars = rest.chars();
                (chars.next(), chars.as_str())
            }),
        }
    }

    /// `text` before the run at its end.
    fn strip_end<'a>(&self, text: &'a str) -> Option<&'a str> {
        match self {
            Self::Exact(run) => text.strip_suffix(run.as_str()),
            Self::Places(places) => strip_places(places, text, true, |rest| {
                let mut chars = rest.chars();
                (chars.next_back(), chars.as_str())
            }),
        }
    }

    /// `text` after the first run in it.
    fn strip_through<'a>(&self, text: &'a str) -> Option<&'a str> {
        if let Self::Exact(run) = self { return text.split_once(run.as_str()).map(|(_, after)| after); }
        first_run(self, text, Run::strip_start, |rest| {
            let mut chars = rest.chars();
            (chars.next(), chars.as_str())
        })
    }
}

impl Place {
    fn of(ch: char, case_insensitive: bool) -> Self {
        match case_mode(ch, case_insensitive) {
            CaseMode::Literal => return Self::Char(ch),
            CaseMode::FoldedI => return Self::FoldedI,
            CaseMode::Unicode => {}
        }
        let mut cases = ClassUnicode::new([ClassUnicodeRange::new(ch, ch)]);
        // Without its Unicode tables, regex-syntax cannot fold, and the workspace builds it with them.
        if cases.try_case_fold_simple().is_err() { return Self::Char(ch); }
        let cases: Vec<char> = cases.ranges().iter().flat_map(|range| range.start()..=range.end()).collect();
        if needs_class(cases.len()) { Self::OneOf(cases) } else { Self::Char(ch) }
    }
}

/// The patterns of one evaluation, which come row by row. Keeps the last one, for rows with equal patterns.
pub struct LikePatterns<'a> {
    escape: Option<char>,
    case_insensitive: bool,
    allocation: &'a AllocationScope,
    last: Option<(String, LikeProgram, Arc<MemoryReservation>)>,
}

impl<'a> LikePatterns<'a> {
    pub fn new(escape: Option<char>, case_insensitive: bool, allocation: &'a AllocationScope) -> Self {
        Self { escape, case_insensitive, allocation, last: None }
    }

    /// The compiled `pattern`, charged before it is compiled. `None` as for [`LikeProgram::new`].
    pub fn compiled(&mut self, pattern: &str) -> Result<Option<&LikeProgram>> {
        let cached = self.last.as_ref().map(|(last, ..)| last.as_bytes());
        if compile_needed(cached, pattern.as_bytes()) {
            self.last = None;
            let charge = self.allocation.memory_budget().reserve(checked_add(retained_size(pattern.len()), pattern.len())?)?;
            let Some(program) = LikeProgram::new(pattern, self.escape, self.case_insensitive) else { return Ok(None) };
            self.last = Some((pattern.to_owned(), program, charge));
        }
        Ok(self.last.as_ref().map(|(_, program, _)| program))
    }
}

#[cfg(test)]
mod tests {
    use rtdb_budget::memory::MemoryBudget;

    use super::*;

    /// The definition: the pattern as a regular expression.
    fn defined(pattern: &str, escape: Option<char>, case_insensitive: bool) -> Option<regex::Regex> {
        let mut lowered = String::from("(?s)\\A");
        let mut chars = pattern.chars();
        while let Some(ch) = chars.next() {
            let literal = match ch {
                ch if escape == Some(ch) => chars.next()?,
                '%' => { lowered.push_str(".*"); continue; }
                '_' => { lowered.push('.'); continue; }
                ch => ch,
            };
            if case_insensitive && matches!(literal, 'I' | 'i' | 'İ' | 'ı') { lowered.push_str("[Iiİı]"); }
            else { lowered.push_str(&regex::escape(&literal.to_string())); }
        }
        lowered.push_str("\\z");
        Some(regex::RegexBuilder::new(&lowered).case_insensitive(case_insensitive).build().unwrap())
    }

    fn words(alphabet: &[char], longest: usize) -> Vec<String> {
        let mut all = vec![String::new()];
        let mut last = all.clone();
        for _ in 0..longest {
            last = last.iter().flat_map(|word| alphabet.iter().map(move |ch| format!("{word}{ch}"))).collect();
            all.extend(last.iter().cloned());
        }
        all
    }

    fn agrees(patterns: &[String], texts: &[String], escape: Option<char>, case_insensitive: bool) {
        for pattern in patterns {
            let (program, defined) = (LikeProgram::new(pattern, escape, case_insensitive), defined(pattern, escape, case_insensitive));
            assert_eq!(program.is_some(), defined.is_some(), "{pattern:?}");
            let Some((program, defined)) = program.zip(defined) else { continue };
            for text in texts {
                assert_eq!(program.is_match(text), defined.is_match(text), "{text:?} LIKE {pattern:?}, any case: {case_insensitive}");
            }
        }
    }

    #[test]
    fn middle_runs_retry_at_the_next_scalar_and_stop_at_the_first_fit() {
        let run = Run::Places(vec![Place::Any, Place::Char('x')]);
        assert_eq!(run.strip_through("🦀éxx"), Some("x"));
        assert_eq!(run.strip_through("éx🦀x"), Some("🦀x"));
        assert_eq!(run.strip_through("x"), None);
        assert_eq!(run.strip_through(""), None);
        assert_eq!(run.strip_through("xé🦀"), None);
    }

    #[test]
    fn anchors_consume_distinct_scalars_at_both_ends() {
        let program = LikeProgram::new("x_%_y", None, false).unwrap();
        assert!(program.is_match("x🦀éy"));
        assert!(!program.is_match("x🦀y"));
        assert!(!program.is_match("x🦀yé"));
        let program = LikeProgram::new("%_a%b_%", None, false).unwrap();
        assert!(program.is_match("éab🦀"));
        assert!(!program.is_match("éb🦀a"));
        assert!(!LikeProgram::new("_", None, false).unwrap().is_match("é🦀"));
    }

    #[test]
    fn a_pattern_matches_what_its_regular_expression_matches() {
        agrees(&words(&['a', 'é', '%', '_'], 5), &words(&['a', 'é', '\n'], 5), None, false);
        agrees(&words(&['a', '!', '%', '_'], 4), &words(&['a', '!', '%', '_'], 4), Some('!'), false);
        for escape in ['%', '_'] {
            let samples = words(&['a', '%', '_'], 3);
            agrees(&samples, &samples, Some(escape), false);
        }
        let letters = ['k', 'K', '\u{212a}', 's', 'ſ', 'I', 'i', 'İ', 'ı', 'σ', 'ς', 'Σ', 'ß', 'ẞ', 'ǆ', 'ǅ', '\u{345}', 'ι', '1'];
        agrees(&words(&[&letters[..], &['%', '_']].concat(), 2), &words(&letters, 2), None, true);
    }

    #[test]
    fn each_letter_has_the_cases_of_the_regular_expression() {
        for ch in ('\0'..='\u{ffff}').step_by(7).chain('a'..='z').chain('À'..='ʯ').chain('Ͱ'..='ԯ').chain('Ა'..='Ჿ').chain('Ḁ'..='῿') {
            let (program, defined) = (LikeProgram::new(&ch.to_string(), None, true).unwrap(), defined(&ch.to_string(), None, true).unwrap());
            for other in ch.to_lowercase().chain(ch.to_uppercase()).chain([ch, 'i', 'k', 's', 'ι', 'θ', 'μ']) {
                let other = other.to_string();
                if ch != '%' && ch != '_' { assert_eq!(program.is_match(&other), defined.is_match(&other), "{ch:?} {other:?}"); }
            }
        }
    }

    #[test]
    fn a_pattern_is_charged_before_it_is_compiled_and_kept_for_the_next_row() {
        let memory = MemoryBudget::new(1 << 20);
        let scope = AllocationScope::new(&memory).unwrap();
        let mut patterns = LikePatterns::new(None, false, &scope);
        assert!(patterns.compiled("a%").unwrap().unwrap().is_match("ab"));
        let held = memory.used_bytes();
        assert!(held > 0);
        assert!(patterns.compiled("a%").unwrap().unwrap().is_match("ac"));
        assert_eq!(memory.used_bytes(), held);
        assert!(patterns.compiled(&"_".repeat(1 << 20)).is_err());
        assert!(!patterns.compiled("b").unwrap().unwrap().is_match("a"));
        drop(patterns);
        drop(scope);
        assert_eq!(memory.used_bytes(), 0);
    }
}

fn append_token(action: Token, ch: char, chars: &mut std::str::Chars<'_>, case_insensitive: bool, runs: &mut Vec<Run>, places: &mut Vec<Place>) -> Option<()> {
    match action {
        Token::FinishRun => runs.push(Run::of(std::mem::take(places))),
        Token::RepeatedPercent => {}
        Token::Escape => places.push(Place::of(chars.next()?, case_insensitive)),
        Token::Any => places.push(Place::Any),
        Token::Literal => places.push(Place::of(ch, case_insensitive)),
    }
    Some(())
}

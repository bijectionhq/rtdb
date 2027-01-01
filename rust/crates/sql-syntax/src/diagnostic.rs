//! Spans and furthest-failure syntax diagnostics (`SyntaxError`) for `rtdb-sql-syntax` (Pass I §3.1).

use std::fmt;
use crate::parser_step::{
    Diagnostic, FailureChoice, Separator, diagnostic, expectation_separator, extend_expectations,
    failure_choice, tied_detail,
};
use rtdb_value::error::Anomaly;

/// Byte-offset span `[start, end)` in the original SQL source text.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Span {
    pub start: usize,
    pub end: usize,
}

impl Span {
    pub const fn new(start: usize, end: usize) -> Self {
        Self { start, end }
    }

    pub const fn empty(at: usize) -> Self {
        Self { start: at, end: at }
    }

    pub const fn merge(self, other: Self) -> Self {
        let (start, end) = crate::parser_step::span_hull(self.start, self.end, other.start, other.end);
        Self { start, end }
    }

    pub fn slice<'a>(self, source: &'a str) -> &'a str {
        source.get(self.start..self.end).unwrap_or("")
    }
}

/// An expectation recorded at a syntax failure point.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Expected {
    Keyword(&'static str),
    Lexeme(&'static str),
    Rule(&'static str),
}

impl fmt::Display for Expected {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Keyword(kw) => write!(f, "keyword {kw}"),
            Self::Lexeme(lexeme) => write!(f, "'{lexeme}'"),
            Self::Rule(rule) => f.write_str(rule),
        }
    }
}

/// What was found at a syntax failure point.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Found {
    EndOfInput,
    Lexeme(String),
    InvalidLexeme(String),
}

impl fmt::Display for Found {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EndOfInput => f.write_str("end of input"),
            Self::Lexeme(text) => write!(f, "'{text}'"),
            Self::InvalidLexeme(msg) => f.write_str(msg),
        }
    }
}

/// The sole syntax error produced by `rtdb-sql-syntax` at the furthest failure point.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SyntaxError {
    pub span: Span,
    pub expected: Vec<Expected>,
    pub found: Found,
    pub detail: Option<String>,
}

impl SyntaxError {
    pub fn new(span: Span, expected: Vec<Expected>, found: Found) -> Self {
        Self { span, expected, found, detail: None }
    }

    pub fn with_detail(span: Span, found: Found, detail: impl rtdb_value::error::Wording) -> Self {
        Self {
            span,
            expected: Vec::new(),
            found,
            detail: Some(detail.worded()),
        }
    }

    pub fn into_anomaly(self) -> Anomaly {
        Anomaly::from_code(crate::errors::SYNTAX_ERROR, self.to_string())
            .with_context("start", (self.span.start as i64).into())
            .with_context("end", (self.span.end as i64).into())
    }

    fn fmt_expectations(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Syntax error at byte {}..{}: expected ", self.span.start, self.span.end)?;
        for (index, item) in self.expected.iter().enumerate() {
            match expectation_separator(index, self.expected.len()) {
                Separator::First => {}
                Separator::Comma => f.write_str(", ")?,
                Separator::Or => f.write_str(" or ")?,
            }
            write!(f, "{item}")?;
        }
        write!(f, ", found {}", self.found)
    }
}

impl fmt::Display for SyntaxError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let count = self.expected.len();
        match diagnostic(self.detail.as_deref(), count) {
            Diagnostic::Detail(detail) => {
                write!(f, "{detail} at byte {}..{} (found {})", self.span.start, self.span.end, self.found)
            }
            Diagnostic::Unexpected => {
                write!(f, "Syntax error at byte {}..{}: unexpected {}", self.span.start, self.span.end, self.found)
            }
            Diagnostic::Expectations => {
                self.fmt_expectations(f)
            }
        }
    }
}

impl std::error::Error for SyntaxError {}

/// Tracks the furthest parse failure so diagnostics pinpoint the deepest failure site.
#[derive(Default)]
pub(crate) struct FurthestError {
    best: Option<SyntaxError>,
}

impl FurthestError {
    pub(crate) fn record(&mut self, error: SyntaxError) {
        self.best = Some(self.merge_with(error));
    }

    /// Takes the recorded failure, joined with `fallback`.
    pub(crate) fn merge_with(&mut self, fallback: SyntaxError) -> SyntaxError {
        let best = self.best.take().map(|error| (error.span.start, error));
        let (mut current, fallback) = match failure_choice(best, fallback.span.start, fallback) {
            FailureChoice::Keep(error) | FailureChoice::Replace(error) => return error,
            FailureChoice::Merge(first, second) => (first, second),
        };
        for exp in fallback.expected {
            let listed = current.expected.contains(&exp);
            extend_expectations(&mut current.expected, exp, listed);
        }
        current.detail = tied_detail(current.detail, fallback.detail);
        current
    }
}

/// Result of lexing or parsing with a [`ParseBudget`](crate::budget::ParseBudget).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ParseError {
    Syntax(SyntaxError),
    Budget(Anomaly),
    /// A terminal work limit with the syntax diagnostic of the POSITION being tried.
    PositionWorkLimit(SyntaxError),
}

impl ParseError {
    pub fn into_anomaly(self) -> Anomaly {
        match self {
            Self::Syntax(err) | Self::PositionWorkLimit(err) => err.into_anomaly(),
            Self::Budget(anomaly) => anomaly,
        }
    }
}

impl From<SyntaxError> for ParseError {
    fn from(err: SyntaxError) -> Self {
        Self::Syntax(err)
    }
}

impl From<Anomaly> for ParseError {
    fn from(err: Anomaly) -> Self {
        Self::Budget(err)
    }
}

impl fmt::Display for ParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Syntax(err) | Self::PositionWorkLimit(err) => err.fmt(f),
            Self::Budget(err) => write!(f, "{err}"),
        }
    }
}

impl std::error::Error for ParseError {}

#[cfg(test)]
#[test]
fn only_tied_failures_extend_the_furthest_expectations() {
    let failure = |at, rule| SyntaxError::new(Span::empty(at), vec![Expected::Rule(rule)], Found::EndOfInput);
    let mut errors = FurthestError::default();
    errors.record(failure(1, "prefix"));
    errors.record(failure(3, "column"));
    errors.record(failure(2, "table"));
    errors.record(failure(3, "column"));
    let best = errors.merge_with(failure(3, "literal"));
    assert_eq!(best.span, Span::empty(3));
    assert_eq!(best.expected, vec![Expected::Rule("column"), Expected::Rule("literal")]);
}

#[cfg(test)]
#[test]
fn a_tie_keeps_the_first_token_and_appends_only_new_expectations() {
    let first = SyntaxError::new(Span::new(3, 5), vec![Expected::Lexeme("+")], Found::Lexeme("ab".into()));
    let second = SyntaxError::new(
        Span::new(3, 6),
        vec![Expected::Rule("value"), Expected::Lexeme("+"), Expected::Rule("value")],
        Found::EndOfInput,
    );
    let mut failures = FurthestError::default();
    failures.record(first.clone());
    let merged = failures.merge_with(second);
    assert_eq!(merged.span, first.span);
    assert_eq!(merged.found, first.found);
    assert_eq!(merged.expected, vec![Expected::Lexeme("+"), Expected::Rule("value")]);
    let earlier = SyntaxError::new(Span::empty(0), vec![], Found::EndOfInput);
    assert_eq!(failures.merge_with(earlier.clone()), earlier);
}

#[cfg(test)]
#[test]
fn span_hull_keeps_both_extremes_in_either_order() {
    let left = Span::empty(0);
    let right = Span::empty(usize::MAX);
    let all = Span::new(0, usize::MAX);
    assert_eq!(left.merge(right), all);
    assert_eq!(right.merge(left), all);
    assert_eq!(all.merge(Span::new(2, 4)), all);
}

#[cfg(test)]
#[test]
fn a_specific_detail_survives_tied_expectations_and_later_explanations() {
    let mut failures = FurthestError::default();
    let mut error = SyntaxError::new(Span::empty(7), vec![], Found::EndOfInput);
    assert_eq!(error.to_string(), "Syntax error at byte 7..7: unexpected end of input");
    error.expected.push(Expected::Rule("a"));
    assert_eq!(error.to_string(), "Syntax error at byte 7..7: expected a, found end of input");
    error.expected.extend([Expected::Rule("b"), Expected::Rule("c")]);
    assert_eq!(error.to_string(), "Syntax error at byte 7..7: expected a, b or c, found end of input");
    failures.record(error.clone());
    error.detail = Some("first".into());
    failures.record(error.clone());
    error.detail = Some("second".into());
    assert_eq!(failures.merge_with(error).to_string(), "first at byte 7..7 (found end of input)");
}

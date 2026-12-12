//! Spans and furthest-failure syntax diagnostics (`SyntaxError`) for `rtdb-sql-syntax` (Pass I §3.1).

use std::fmt;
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
        let start = if self.start <= other.start { self.start } else { other.start };
        let end = if self.end >= other.end { self.end } else { other.end };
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
    Token(&'static str),
    Rule(&'static str),
}

impl fmt::Display for Expected {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Keyword(kw) => write!(f, "keyword {kw}"),
            Self::Token(tok) => write!(f, "'{tok}'"),
            Self::Rule(rule) => f.write_str(rule),
        }
    }
}

/// What was found at a syntax failure point.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Found {
    EndOfInput,
    Token(String),
    InvalidLexeme(String),
}

impl fmt::Display for Found {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EndOfInput => f.write_str("end of input"),
            Self::Token(text) => write!(f, "'{text}'"),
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

    pub fn with_detail(span: Span, found: Found, detail: impl Into<String>) -> Self {
        Self {
            span,
            expected: Vec::new(),
            found,
            detail: Some(detail.into()),
        }
    }

    pub fn into_anomaly(self) -> Anomaly {
        Anomaly::from_code(crate::errors::SYNTAX_ERROR, self.to_string())
            .with_context("start", (self.span.start as i64).into())
            .with_context("end", (self.span.end as i64).into())
    }
}

impl fmt::Display for SyntaxError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(detail) = &self.detail {
            return write!(f, "{detail} at byte {}..{} (found {})", self.span.start, self.span.end, self.found);
        }
        write!(f, "Syntax error at byte {}..{}: ", self.span.start, self.span.end)?;
        if !self.expected.is_empty() {
            f.write_str("expected ")?;
            for (idx, item) in self.expected.iter().enumerate() {
                if idx > 0 {
                    f.write_str(if idx + 1 == self.expected.len() { " or " } else { ", " })?;
                }
                write!(f, "{item}")?;
            }
            write!(f, ", found {}", self.found)
        } else {
            write!(f, "unexpected {}", self.found)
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
        match &mut self.best {
            None => self.best = Some(error),
            Some(current) => {
                if error.span.start > current.span.start {
                    *current = error;
                } else if error.span.start == current.span.start {
                    for exp in error.expected {
                        if !current.expected.contains(&exp) {
                            current.expected.push(exp);
                        }
                    }
                    if current.detail.is_none() {
                        current.detail = error.detail;
                    }
                }
            }
        }
    }

    pub(crate) fn merge_with(&mut self, fallback: SyntaxError) -> SyntaxError {
        self.record(fallback);
        self.best.take().expect("recorded error is present")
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

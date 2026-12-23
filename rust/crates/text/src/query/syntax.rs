//! Bounded Boolean text grammar over analyzed terms.

use std::collections::BTreeMap;

use rtdb_value::error::{Anomaly, Result};

use super::expr::Expr;
use crate::{Analyzer, errors::INVALID_SEARCH_QUERY};

fn invalid(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(INVALID_SEARCH_QUERY, message)
}

fn require(condition: bool, message: impl rtdb_value::error::Wording) -> Result<()> {
    if condition { Ok(()) } else { Err(invalid(message)) }
}

pub(super) const MAX_CLAUSES: usize = 64;
const MAX_DEPTH: usize = 16;
const MAX_PATTERN_CHARS: usize = 64;

impl Expr {
    fn join(
        left: Option<Self>,
        right: Option<Self>,
        combine: impl FnOnce(Box<Self>, Box<Self>) -> Self,
    ) -> Option<Self> {
        match (left, right) {
            (Some(left), Some(right)) => Some(combine(Box::new(left), Box::new(right))),
            (Some(value), None) | (None, Some(value)) => Some(value),
            (None, None) => None,
        }
    }

    pub(super) fn requires_all_terms(&self) -> bool {
        match self {
            Self::Term(_) | Self::Phrase(_) => true,
            Self::And(left, right) => left.requires_all_terms() && right.requires_all_terms(),
            Self::Or(..) | Self::Not(_) => false,
        }
    }

    #[allow(clippy::indexing_slicing, reason = "The parser gave this query's expression only indexes of its own terms and phrases, and the slices hold one item for each.")]
    fn mark_scoring(&self, phrases: &[Vec<usize>], positive: bool, scoring: &mut [bool]) {
        match self {
            Self::Term(index) => scoring[*index] |= positive,
            Self::Phrase(index) => {
                for &term in &phrases[*index] {
                    scoring[term] |= positive;
                }
            },
            Self::And(left, right) | Self::Or(left, right) => {
                left.mark_scoring(phrases, positive, scoring);
                right.mark_scoring(phrases, positive, scoring);
            },
            Self::Not(operand) => operand.mark_scoring(phrases, !positive, scoring),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) enum Pattern {
    Wildcard(Wildcard),
    Fuzzy(Vec<char>, usize),
}

impl Pattern {
    /// What each token that the pattern matches starts with.
    pub(super) fn lead(&self) -> &str {
        match self {
            Self::Wildcard(pattern) => &pattern.lead,
            Self::Fuzzy(..) => "",
        }
    }

    pub(super) fn matches(&self, token: &str) -> bool {
        token.strip_prefix(self.lead()).is_some_and(|rest| match self {
            Self::Wildcard(pattern) => pattern.matches(rest),
            Self::Fuzzy(word, distance) => fuzzy(word, *distance, rest),
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) struct Wildcard {
    /// The characters before the first operator. The masks speak of the pattern after them.
    lead: String,
    literals: BTreeMap<char, u128>,
    stars: u128,
    single: u128,
    end: u128,
}

impl Wildcard {
    fn new(pattern: &[char]) -> Self {
        let (lead, pattern) = pattern.split_at(pattern.iter().position(|character| matches!(character, '*' | '?')).unwrap_or(pattern.len()));
        let mut wildcard = Self {
            lead: lead.iter().collect(),
            literals: BTreeMap::new(),
            stars: 0,
            single: 0,
            end: 1 << pattern.len(),
        };
        for (index, &character) in pattern.iter().enumerate() {
            match character {
                '*' => wildcard.stars |= 1 << index,
                '?' => wildcard.single |= 1 << index,
                _ => *wildcard.literals.entry(character).or_default() |= 1 << index,
            }
        }
        wildcard
    }

    // The bit at i marks a match through the first i pattern characters after the lead.
    // The parser collapses adjacent stars, so a star closure is one step.
    fn matches(&self, rest: &str) -> bool {
        let mut states = 1 | ((self.stars & 1) << 1);
        for character in rest.chars() {
            let literals = self.literals.get(&character).copied().unwrap_or_default();
            let next = (states & self.stars) | ((states & (self.single | literals)) << 1);
            states = next | ((next & self.stars) << 1);
            if states == 0 {
                return false;
            }
        }
        states & self.end != 0
    }
}

// Only cells within the edit-distance band can produce an admitted match.
#[allow(clippy::indexing_slicing, reason = "The parser admits at most `MAX_PATTERN_CHARS` characters, and every column stays within the word.")]
fn fuzzy(word: &[char], distance: usize, token: &str) -> bool {
    if token.len() > (word.len() + distance) * 4 {
        return false;
    }
    let outside = distance + 1;
    let mut previous = [outside; MAX_PATTERN_CHARS + 1];
    let mut current = previous;
    for (column, cell) in previous
        .iter_mut()
        .take(distance.min(word.len()) + 1)
        .enumerate()
    {
        *cell = column;
    }
    let mut length = 0;
    for character in token.chars() {
        length += 1;
        if length > word.len() + distance {
            return false;
        }
        let start = length.saturating_sub(distance);
        let end = (length + distance).min(word.len());
        if start == 0 {
            current[0] = length;
        } else {
            current[start - 1] = outside;
        }
        for column in start.max(1)..=end {
            current[column] = (previous[column] + 1)
                .min(current[column - 1] + 1)
                .min(previous[column - 1] + usize::from(word[column - 1] != character));
        }
        if end < word.len() {
            current[end + 1] = outside;
        }
        std::mem::swap(&mut previous, &mut current);
    }
    length.abs_diff(word.len()) <= distance && previous[word.len()] <= distance
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Lexeme<'a> {
    Word(&'a str),
    Phrase(&'a str),
    And,
    Or,
    Not,
    Open,
    Close,
}

fn lex(mut text: &str) -> Result<Vec<Lexeme<'_>>> {
    let mut tokens = Vec::new();
    loop {
        text = text.trim_start();
        let mut characters = text.chars();
        let Some(first) = characters.next() else {
            return Ok(tokens);
        };
        let after = characters.as_str();
        require(tokens.len() < MAX_CLAUSES * 2, "Search query has too many clauses")?;
        let (token, rest) = match first {
            '(' => (Lexeme::Open, after),
            ')' => (Lexeme::Close, after),
            '"' => {
                let (phrase, rest) = after.split_once('"').ok_or_else(|| invalid("Unclosed search phrase"))?;
                (Lexeme::Phrase(phrase), rest)
            },
            _ => {
                let end = text
                    .find(|character: char| {
                        character.is_whitespace() || matches!(character, '(' | ')' | '"')
                    })
                    .unwrap_or(text.len());
                let (word, rest) = text.split_at(end);
                let token = match word {
                    "AND" => Lexeme::And,
                    "OR" => Lexeme::Or,
                    "NOT" => Lexeme::Not,
                    _ => Lexeme::Word(word),
                };
                (token, rest)
            },
        };
        tokens.push(token);
        text = rest;
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) struct Syntax {
    pub(super) expr: Option<Expr>,
    pub(super) terms: Vec<String>,
    pub(super) phrases: Vec<Vec<usize>>,
    pub(super) patterns: Vec<(usize, Pattern)>,
    pub(super) scoring: Vec<bool>,
}

struct Parser<'a> {
    tokens: std::iter::Peekable<std::vec::IntoIter<Lexeme<'a>>>,
    analyzer: Analyzer,
    syntax: Syntax,
    term_ids: BTreeMap<String, usize>,
    clauses: usize,
}

impl Syntax {
    pub(super) fn parse(analyzer: Analyzer, text: &str) -> Result<Self> {
        let mut parser = Parser {
            tokens: lex(text)?.into_iter().peekable(),
            analyzer,
            syntax: Self {
                expr: None,
                terms: Vec::new(),
                phrases: Vec::new(),
                patterns: Vec::new(),
                scoring: Vec::new(),
            },
            term_ids: BTreeMap::new(),
            clauses: 0,
        };
        if parser.tokens.peek().is_some() {
            let expr = parser.or(0)?;
            require(parser.tokens.next().is_none(), "Unexpected closing parenthesis in search query")?;
            parser.syntax.expr = expr;
        }
        let syntax = &mut parser.syntax;
        syntax.scoring.resize(syntax.terms.len(), false);
        if let Some(expr) = &syntax.expr {
            expr.mark_scoring(&syntax.phrases, true, &mut syntax.scoring);
        }
        Ok(parser.syntax)
    }
}

impl Parser<'_> {
    fn take(&mut self, token: Lexeme<'_>) -> bool {
        self.tokens.next_if(|next| *next == token).is_some()
    }

    fn or(&mut self, depth: usize) -> Result<Option<Expr>> {
        let mut expr = self.and(depth)?;
        while self.take(Lexeme::Or) {
            expr = Expr::join(expr, self.and(depth)?, Expr::Or);
        }
        Ok(expr)
    }

    fn and(&mut self, depth: usize) -> Result<Option<Expr>> {
        let mut expr = self.operand(depth)?;
        while self.take(Lexeme::And)
            || matches!(
                self.tokens.peek(),
                Some(Lexeme::Word(_) | Lexeme::Phrase(_) | Lexeme::Open | Lexeme::Not)
            )
        {
            expr = Expr::join(expr, self.operand(depth)?, Expr::And);
        }
        Ok(expr)
    }

    fn operand(&mut self, depth: usize) -> Result<Option<Expr>> {
        require(depth <= MAX_DEPTH, "Search query is nested too deeply")?;
        match self
            .tokens
            .next()
            .ok_or_else(|| invalid("Expected a search term or group"))?
        {
            Lexeme::Not => Ok(self
                .operand(depth + 1)?
                .map(|expr| Expr::Not(Box::new(expr)))),
            Lexeme::Open => {
                let expr = self.or(depth + 1)?;
                require(self.take(Lexeme::Close), "Unclosed search group")?;
                Ok(expr)
            },
            Lexeme::Word(word) if word.contains(['*', '?', '~']) => self.pattern(word).map(Some),
            Lexeme::Word(word) => {
                let mut expr = None;
                for word in self.analyzer.tokens(word) {
                    let term = self.term(word, None)?;
                    expr = Expr::join(expr, Some(Expr::Term(term)), Expr::And);
                }
                Ok(expr)
            },
            Lexeme::Phrase(phrase) => {
                let words = self.analyzer.tokens(phrase);
                let terms = words
                    .into_iter()
                    .map(|word| self.term(word, None))
                    .collect::<Result<Vec<_>>>()?;
                Ok(match terms.as_slice() {
                    [] => None,
                    [term] => Some(Expr::Term(*term)),
                    _ => {
                        let index = self.syntax.phrases.len();
                        self.syntax.phrases.push(terms);
                        Some(Expr::Phrase(index))
                    },
                })
            },
            Lexeme::And | Lexeme::Or | Lexeme::Close => {
                Err(invalid("Expected a search term or group"))
            },
        }
    }

    fn term(&mut self, word: String, pattern: Option<Pattern>) -> Result<usize> {
        self.clauses += 1;
        require(self.clauses <= MAX_CLAUSES, format!("Search query has more than {MAX_CLAUSES} analyzed terms"))?;
        let index = self.syntax.terms.len();
        if let Some(&existing) = self.term_ids.get(&word) {
            return Ok(existing);
        }
        if let Some(pattern) = pattern {
            self.syntax.patterns.push((index, pattern));
        }
        self.term_ids.insert(word.clone(), index);
        self.syntax.terms.push(word);
        Ok(index)
    }

    fn pattern(&mut self, word: &str) -> Result<Expr> {
        if let Some((word, suffix)) = word.split_once('~') {
            let distance = match suffix {
                "" | "1" => 1,
                "2" => 2,
                _ => return Err(invalid("A fuzzy term takes ~, ~1 or ~2")),
            };
            require(!word.contains(['*', '?']), "A fuzzy term cannot contain wildcards")?;
            let words = self.analyzer.tokens(word);
            let [normalized] = words.as_slice() else {
                return Err(invalid("A fuzzy term requires one analyzed word"))
            };
            let characters = normalized.chars().collect::<Vec<_>>();
            require((distance + 1..=MAX_PATTERN_CHARS).contains(&characters.len()), format!("A fuzzy term must be longer than its edit distance and at most \
                 {MAX_PATTERN_CHARS} characters"))?;
            return Ok(Expr::Term(self.term(
                format!("{normalized}~{distance}"),
                Some(Pattern::Fuzzy(characters, distance)),
            )?));
        }
        // Normalize literal fragments without stemming incomplete words.
        let normalize = if self.analyzer == Analyzer::Simple {
            Analyzer::Simple
        } else {
            Analyzer::Standard
        };
        let mut pattern = Vec::new();
        let mut literal = false;
        let mut rest = word;
        while !rest.is_empty() {
            let end = rest.find(['*', '?']).unwrap_or(rest.len());
            let (fragment, tail) = rest.split_at(end);
            if !fragment.is_empty() {
                let words = normalize.tokens(fragment);
                let [word] = words.as_slice() else {
                    return Err(invalid("A wildcard fragment requires one normalized word"))
                };
                literal = true;
                pattern.extend(word.chars());
            }
            let mut tail = tail.chars();
            if let Some(operator) = tail.next() {
                if operator != '*' || pattern.last() != Some(&'*') {
                    pattern.push(operator);
                }
                rest = tail.as_str();
            } else {
                break;
            }
        }
        require(literal && pattern.len() <= MAX_PATTERN_CHARS, format!("A wildcard requires a literal and at most {MAX_PATTERN_CHARS} characters"))?;
        Ok(Expr::Term(self.term(
            pattern.iter().collect(),
            Some(Pattern::Wildcard(Wildcard::new(&pattern))),
        )?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(text: &str) -> Syntax {
        Syntax::parse(Analyzer::Simple, text).unwrap()
    }

    #[test]
    fn not_binds_before_and_and_binds_before_or() {
        let term = |index| Box::new(Expr::Term(index));
        let except = Box::new(Expr::Not(term(2)));
        let query = parse("red OR fox NOT blue");
        assert_eq!(query.expr, Some(Expr::Or(term(0), Box::new(Expr::And(term(1), except)))));
        assert_eq!(query.scoring, [true, true, false]);
        let expression = query.expr.unwrap();
        assert!(expression.matches(&[1, 0, 1], &[]));
        assert!(expression.matches(&[0, 1, 0], &[]));
        assert!(!expression.matches(&[0, 1, 1], &[]));
    }

    #[test]
    fn grouping_phrases_and_double_negation_preserve_operands() {
        let query = parse(r#"NOT NOT ("red red fox" OR blue)"#);
        assert_eq!(query.terms, ["red", "fox", "blue"]);
        assert_eq!(query.phrases, [vec![0, 0, 1]]);
        assert_eq!(query.scoring, [true, true, true]);
        let expression = query.expr.unwrap();
        assert!(!expression.requires_all_terms());
        assert!(!expression.matches(&[2, 1, 0], &[false]));
        assert!(expression.matches(&[2, 1, 0], &[true]));
        assert!(expression.matches(&[0, 0, 1], &[false]));
    }

    #[test]
    fn wildcard_and_fuzzy_use_normalized_character_patterns() {
        let query = parse("F**?x café~1 book~2");
        assert_eq!(query.terms, ["f*?x", "café~1", "book~2"]);
        let [(_, wildcard), (_, one_edit), (_, two_edits)] = query.patterns.as_slice() else {
            panic!("expected three patterns");
        };
        assert!(wildcard.matches("fénix"));
        assert!(!wildcard.matches("fx"));
        assert!(one_edit.matches("cafe"));
        assert!(!one_edit.matches("cafeteria"));
        assert!(two_edits.matches("bo"));
        assert!(!two_edits.matches("b"));
    }

    #[test]
    fn a_pattern_matches_only_tokens_that_start_with_its_lead() {
        for (analyzer, text, lead, matched, refused) in [
            (Analyzer::Simple, "ÉT*", "ét", &["ét", "été", "étét"][..], &["", "é", "e\u{301}t", "xét"][..]),
            (Analyzer::Standard, "STRAß*e", "strass", &["strasse", "strassene"], &["strass", "straße", "stras"]),
            (Analyzer::Standard, "ﬁ?e", "fi", &["file", "fire"], &["fie", "ﬁle", "filed"]),
            (Analyzer::Simple, "*ab", "", &["ab", "xab", "abab"], &["", "b", "aba"]),
            (Analyzer::Simple, "a?a*a", "a", &["axaa", "aaaa"], &["a", "axa", "aa"]),
            (Analyzer::Simple, "book~1", "", &["book", "ook", "brook"], &["ok"]),
        ] {
            let query = Syntax::parse(analyzer, text).unwrap();
            let [(_, pattern)] = query.patterns.as_slice() else { panic!("expected one pattern") };
            assert_eq!(pattern.lead(), lead, "{text}");
            for token in matched { assert!(pattern.matches(token), "{text} and {token}"); }
            for token in refused { assert!(!pattern.matches(token), "{text} and {token}"); }
        }
    }

    #[test]
    fn malformed_or_over_limit_queries_have_a_typed_refusal() {
        for query in [
            "red AND".into(), "OR red".into(), "NOT".into(), "()".into(), "(red".into(),
            "red)".into(), "\"red".into(), "*?".into(), "re*~1".into(), "r~1".into(), "red~3".into(),
            format!("{}x", "NOT ".repeat(MAX_DEPTH + 1)),
            format!("{}*", "x".repeat(MAX_PATTERN_CHARS)),
            "x ".repeat(MAX_CLAUSES + 1),
            format!("\"{}\"", "red ".repeat(MAX_CLAUSES + 1)),
        ] {
            assert_eq!(Syntax::parse(Analyzer::Simple, &query).unwrap_err().code, INVALID_SEARCH_QUERY, "{query}");
        }
        assert!(parse(&"x ".repeat(MAX_CLAUSES)).expr.is_some());
        assert!(parse(&format!("{}*", "x".repeat(MAX_PATTERN_CHARS - 1))).expr.is_some());
        assert!(parse(&format!("{}x", "NOT ".repeat(MAX_DEPTH))).expr.is_some());
    }
}

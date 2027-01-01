//! Bounded Boolean text grammar over analyzed terms.

use std::collections::BTreeMap;

use rtdb_value::error::{Anomaly, Result};

use super::expr::Expr;
use crate::{Analyzer, errors::INVALID_SEARCH_QUERY, letters};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod syntax_step;
use syntax_step::{Kind, Operator};

fn invalid(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(INVALID_SEARCH_QUERY, message)
}

fn require(condition: bool, message: impl rtdb_value::error::Wording) -> Result<()> {
    if condition { Ok(()) } else { Err(invalid(message)) }
}

pub(super) const MAX_CLAUSES: usize = 64;
const MAX_DEPTH: usize = 16;
const MAX_PATTERN_CHARS: usize = 64;

fn mark_phrase(terms: &[usize], scoring: &mut [bool], positive: bool) {
    for &term in terms {
        syntax_step::scoring_term(scoring, term, positive);
    }
}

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
            Self::Term(index) => syntax_step::scoring_term(scoring, *index, positive),
            Self::Phrase(index) => {
                mark_phrase(&phrases[*index], scoring, positive);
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
    /// Each token that the pattern matches starts with one of these. None of them starts with another.
    pub(super) fn leads(&self) -> &[String] {
        static ANYTHING: [String; 1] = [String::new()];
        match self {
            Self::Wildcard(pattern) => &pattern.leads,
            Self::Fuzzy(..) => &ANYTHING,
        }
    }

    pub(super) fn matches(&self, token: &str) -> bool {
        self.leads().iter().find_map(|lead| token.strip_prefix(lead.as_str())).is_some_and(|rest| match self {
            Self::Wildcard(pattern) => pattern.matches(rest),
            Self::Fuzzy(word, distance) => fuzzy(word, *distance, rest),
        })
    }
}

/// One position of a wildcard pattern.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Symbol {
    /// Zero or more characters.
    Many,
    /// One character.
    One,
    Letter(char),
    /// The lowercase of a capital sigma that may or may not end its word, because an operator hides what stands beside it.
    Sigma,
}

const SIGMAS: [char; 2] = ['σ', 'ς'];

impl Symbol {
    fn is_operator(self) -> bool {
        match self {
            Self::Many | Self::One => true,
            Self::Letter(_) | Self::Sigma => false,
        }
    }

    /// The character in the name of the pattern. No normalized letter is an operator or a capital sigma.
    fn name(self) -> char {
        match self {
            Self::Many => '*',
            Self::One => '?',
            Self::Letter(letter) => letter,
            Self::Sigma => 'Σ',
        }
    }
}

/// The letters that a part of a word has in the tokens of `analyzer`, or `None` when the part is not within one word.
/// `starts` and `ends` say whether the part starts and ends its word.
fn letters_of(analyzer: Analyzer, part: &str, starts: bool, ends: bool) -> Option<Vec<Symbol>> {
    if analyzer != Analyzer::Simple {
        // The other analyzers fold both sigmas into one, so no letter depends on what stands beside it.
        let words = analyzer.tokens(part);
        let [word] = words.as_slice() else { return None };
        return Some(word.chars().map(Symbol::Letter).collect());
    }
    let mut words = part.split(|character: char| !letters::is_alphanumeric(character)).filter(|word| !word.is_empty());
    let (word, None) = (words.next()?, words.next()) else { return None };
    Some(contextual_letters(word, starts, ends))
}

fn contextual_letters(word: &str, starts: bool, ends: bool) -> Vec<Symbol> {
    let lowered = |text: &str| {
        let mut characters = Vec::new();
        letters::lowercase_word(text, |character| characters.push(character));
        characters
    };
    // A cased letter before a sigma can make it final, and one after it cannot. So the word with only the first and the
    // word with only the second have the two forms of each sigma that something hidden decides.
    let (before, after) = (if starts { "" } else { "a" }, if ends { "" } else { "a" });
    let last = lowered(&format!("{before}{word}")).into_iter().skip(before.len());
    let inner = lowered(&format!("{word}{after}")).into_iter();
    last.zip(inner).map(|(last, inner)| match syntax_step::stable_letter(last, inner) {
        Some(letter) => Symbol::Letter(letter),
        None => Symbol::Sigma,
    }).collect()
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) struct Wildcard {
    /// What can stand before the first operator. The masks speak of the pattern after it.
    leads: Vec<String>,
    literals: BTreeMap<char, u128>,
    stars: u128,
    single: u128,
    end: u128,
}

impl Wildcard {
    fn new(pattern: &[Symbol]) -> Self {
        let (lead, pattern) = pattern.split_at(syntax_step::fragment_end(pattern.iter().position(|symbol| symbol.is_operator()), pattern.len()));
        let mut wildcard = Self {
            leads: lead_forms(lead),
            literals: BTreeMap::new(),
            stars: 0,
            single: 0,
            end: 1 << pattern.len(),
        };
        for (index, &symbol) in pattern.iter().enumerate() {
            wildcard.add_symbol(index, symbol);
        }
        wildcard
    }

    fn add_symbol(&mut self, index: usize, symbol: Symbol) {
        let mut admit = |letter| *self.literals.entry(letter).or_default() |= 1 << index;
        match symbol {
            Symbol::Many => self.stars |= 1 << index,
            Symbol::One => self.single |= 1 << index,
            Symbol::Letter(letter) => admit(letter),
            Symbol::Sigma => SIGMAS.into_iter().for_each(admit),
        }
    }

    /// The positions that take exactly `character`.
    fn taken(&self, character: char) -> u128 { self.single | self.literals.get(&character).copied().unwrap_or_default() }

    // The bit at i marks a match through the first i pattern characters after the lead.
    // The parser collapses adjacent stars, so a star closure is one step.
    fn matches(&self, rest: &str) -> bool {
        let mut states = syntax_step::first_states(self.stars);
        for character in rest.chars() {
            states = syntax_step::next_states(states, self.stars, self.taken(character));
            if states == 0 {
                return false;
            }
        }
        states & self.end != 0
    }
}

/// What stands before the first operator, once with each form of an undecided sigma.
fn lead_forms(lead: &[Symbol]) -> Vec<String> {
    let lead_with = |sigma: char| lead.iter().map(|&symbol| if symbol == Symbol::Sigma { sigma } else { symbol.name() }).collect::<String>();
    let mut leads: Vec<_> = SIGMAS.map(lead_with).into();
    leads.dedup();
    leads
}

#[allow(clippy::indexing_slicing, reason = "The parser admits at most `MAX_PATTERN_CHARS` characters.")]
fn fuzzy(word: &[char], distance: usize, token: &str) -> bool {
    if syntax_step::bytes_beyond(token.len(), word.len(), distance) {
        return false;
    }
    let mut edits = Edits::new(word, distance);
    for character in token.chars() {
        if !edits.take(character) {
            return false;
        }
    }
    syntax_step::is_near(edits.length, word.len(), edits.previous[word.len()], distance)
}

/// The edits between the first `length` characters of a token and each start of `word`, exact up to `distance`.
struct Edits<'a> {
    word: &'a [char],
    distance: usize,
    length: usize,
    previous: [usize; MAX_PATTERN_CHARS + 1],
    current: [usize; MAX_PATTERN_CHARS + 1],
}

impl<'a> Edits<'a> {
    fn new(word: &'a [char], distance: usize) -> Self {
        let mut previous = [distance + 1; MAX_PATTERN_CHARS + 1];
        let current = previous;
        for (column, cell) in previous.iter_mut().take(distance.min(word.len()) + 1).enumerate() {
            *cell = column;
        }
        Self { word, distance, length: 0, previous, current }
    }

    /// `false` once the token is too long for any match. Only cells within the band can produce an admitted match.
    #[allow(clippy::indexing_slicing, reason = "The parser admits at most `MAX_PATTERN_CHARS` characters, and every column stays within the word.")]
    fn take(&mut self, character: char) -> bool {
        self.length += 1;
        let Some(band) = syntax_step::band_of(self.length, self.word.len(), self.distance) else { return false };
        let outside = self.distance + 1;
        let (edge, value) = syntax_step::left_edge(band.start, self.length, outside);
        syntax_step::set_edge(&mut self.current, edge, value);
        for column in band.start.max(1)..=band.end {
            let differs = self.word[column - 1] != character;
            self.current[column] = syntax_step::cheapest(self.previous[column], self.current[column - 1], self.previous[column - 1], differs);
        }
        if band.end < self.word.len() {
            self.current[band.end + 1] = outside;
        }
        std::mem::swap(&mut self.previous, &mut self.current);
        true
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Lexeme<'a> {
    Word(&'a str),
    Phrase(&'a str),
    Operator(Operator),
}

impl Lexeme<'_> {
    fn kind(&self) -> Kind {
        match self {
            Self::Word(_) => Kind::Word,
            Self::Phrase(_) => Kind::Phrase,
            Self::Operator(op) => syntax_step::operator_kind(*op),
        }
    }
}

fn lex(mut text: &str) -> Result<Vec<Lexeme<'_>>> {
    let mut tokens = Vec::new();
    loop {
        text = text.trim_start();
        let mut characters = text.chars();
        let Some(first) = characters.next() else {
            return Ok(tokens);
        };
        require(syntax_step::has_room(tokens.len(), MAX_CLAUSES * 2), "Search query has too many clauses")?;
        let (token, rest) = lexeme(first, characters.as_str(), text)?;
        tokens.push(token);
        text = rest;
    }
}

/// The lexeme that `text` starts with, and what stands behind it. `text` is `first` and then `after`.
fn lexeme<'a>(first: char, after: &'a str, text: &'a str) -> Result<(Lexeme<'a>, &'a str)> {
    Ok(match first {
        '(' => (Lexeme::Operator(Operator::Open), after),
        ')' => (Lexeme::Operator(Operator::Close), after),
        '"' => {
            let (phrase, rest) = after.split_once('"').ok_or_else(|| invalid("Unclosed search phrase"))?;
            (Lexeme::Phrase(phrase), rest)
        },
        _ => word_lexeme(text),
    })
}

fn word_lexeme(text: &str) -> (Lexeme<'_>, &str) {
    let end = syntax_step::fragment_end(text.find(|ch: char| syntax_step::ends_word(ch.into(), ch.is_whitespace())), text.len());
    let (word, rest) = text.split_at(end);
    let token = match word {
        "AND" => Lexeme::Operator(Operator::And),
        "OR" => Lexeme::Operator(Operator::Or),
        "NOT" => Lexeme::Operator(Operator::Not),
        _ => Lexeme::Word(word),
    };
    (token, rest)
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
        while self.take(Lexeme::Operator(Operator::Or)) {
            expr = Expr::join(expr, self.and(depth)?, Expr::Or);
        }
        Ok(expr)
    }

    fn and(&mut self, depth: usize) -> Result<Option<Expr>> {
        let mut expr = self.operand(depth)?;
        while self.take(Lexeme::Operator(Operator::And)) || self.tokens.peek().is_some_and(|next| syntax_step::starts_operand(next.kind())) {
            expr = Expr::join(expr, self.operand(depth)?, Expr::And);
        }
        Ok(expr)
    }

    fn operand(&mut self, depth: usize) -> Result<Option<Expr>> {
        require(syntax_step::within(depth, MAX_DEPTH), "Search query is nested too deeply")?;
        match self
            .tokens
            .next()
            .ok_or_else(|| invalid("Expected a search term or group"))?
        {
            Lexeme::Operator(op) => self.operator_operand(op, depth),
            Lexeme::Word(word) => self.words(word),
            Lexeme::Phrase(phrase) => self.phrase(phrase),
        }
    }

    fn operator_operand(&mut self, op: Operator, depth: usize) -> Result<Option<Expr>> {
        match op {
            Operator::Not => Ok(self.operand(depth + 1)?.map(|expr| Expr::Not(Box::new(expr)))),
            Operator::Open => self.group(depth + 1),
            Operator::And | Operator::Or | Operator::Close => Err(invalid("Expected a search term or group")),
        }
    }

    fn group(&mut self, depth: usize) -> Result<Option<Expr>> {
        let expr = self.or(depth)?;
        require(self.take(Lexeme::Operator(Operator::Close)), "Unclosed search group")?;
        Ok(expr)
    }

    fn words(&mut self, word: &str) -> Result<Option<Expr>> {
        if word.contains(['*', '?', '~']) { return self.pattern(word).map(Some); }
        let mut expr = None;
        for word in self.analyzer.tokens(word) {
            let term = self.term(word, None)?;
            expr = Expr::join(expr, Some(Expr::Term(term)), Expr::And);
        }
        Ok(expr)
    }

    fn phrase(&mut self, phrase: &str) -> Result<Option<Expr>> {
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
    }

    fn term(&mut self, word: String, pattern: Option<Pattern>) -> Result<usize> {
        self.clauses += 1;
        require(syntax_step::within(self.clauses, MAX_CLAUSES), format!("Search query has more than {MAX_CLAUSES} analyzed terms"))?;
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
        match word.split_once('~') {
            Some((word, suffix)) => self.fuzzy_term(word, suffix),
            None => self.wildcard_term(word),
        }
    }

    fn fuzzy_term(&mut self, word: &str, suffix: &str) -> Result<Expr> {
        let distance = syntax_step::edit_distance(suffix.as_bytes()).ok_or_else(|| invalid("A fuzzy term takes ~, ~1 or ~2"))?;
        require(!word.contains(['*', '?']), "A fuzzy term cannot contain wildcards")?;
        let words = self.analyzer.tokens(word);
        let [normalized] = words.as_slice() else {
            return Err(invalid("A fuzzy term requires one analyzed word"))
        };
        let characters = normalized.chars().collect::<Vec<_>>();
        require(syntax_step::fuzzy_fits(characters.len(), distance, MAX_PATTERN_CHARS), format!("A fuzzy term must be longer than its edit distance and at most \
             {MAX_PATTERN_CHARS} characters"))?;
        Ok(Expr::Term(self.term(
            format!("{normalized}~{distance}"),
            Some(Pattern::Fuzzy(characters, distance)),
        )?))
    }

    fn wildcard_term(&mut self, word: &str) -> Result<Expr> {
        // Normalize literal fragments without stemming incomplete words.
        let normalize = if self.analyzer == Analyzer::Simple {
            Analyzer::Simple
        } else {
            Analyzer::Standard
        };
        let (pattern, literal) = symbols_of(normalize, word)?;
        require(syntax_step::wildcard_fits(literal, pattern.len(), MAX_PATTERN_CHARS), format!("A wildcard requires a literal and at most {MAX_PATTERN_CHARS} characters"))?;
        Ok(Expr::Term(self.term(
            pattern.iter().map(|symbol| symbol.name()).collect(),
            Some(Pattern::Wildcard(Wildcard::new(&pattern))),
        )?))
    }
}

/// The symbols of a wildcard, and whether one of its fragments is a literal.
fn symbols_of(normalize: Analyzer, word: &str) -> Result<(Vec<Symbol>, bool)> {
    let mut pattern = Vec::new();
    let mut literal = false;
    let mut rest = word;
    while !rest.is_empty() {
        let (fragment, tail) = rest.split_at(syntax_step::fragment_end(rest.find(['*', '?']), rest.len()));
        literal |= push_fragment(&mut pattern, normalize, fragment, tail.is_empty())?;
        let mut tail = tail.chars();
        let Some(operator) = tail.next() else { break };
        push_operator(&mut pattern, operator);
        rest = tail.as_str();
    }
    Ok((pattern, literal))
}

/// Adds the letters of `fragment`, which `ends` its word or not. Whether there was one.
fn push_fragment(pattern: &mut Vec<Symbol>, normalize: Analyzer, fragment: &str, ends: bool) -> Result<bool> {
    if fragment.is_empty() { return Ok(false); }
    let letters = letters_of(normalize, fragment, pattern.is_empty(), ends)
        .ok_or_else(|| invalid("A wildcard fragment requires one normalized word"))?;
    pattern.extend(letters);
    Ok(true)
}

fn push_operator(pattern: &mut Vec<Symbol>, operator: char) {
    let operator = if operator == '*' { Symbol::Many } else { Symbol::One };
    if syntax_step::keeps_operator(operator == Symbol::Many, pattern.last() == Some(&Symbol::Many)) {
        pattern.push(operator);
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
            assert_eq!(pattern.leads(), [lead], "{text}");
            for token in matched { assert!(pattern.matches(token), "{text} and {token}"); }
            for token in refused { assert!(!pattern.matches(token), "{text} and {token}"); }
        }
    }

    #[test]
    fn a_capital_sigma_beside_an_operator_matches_both_of_its_lowercase_forms() {
        for (text, name, leads, matched, refused) in [
            ("ΟΣ*", "οΣ*", &["οσ", "ος"][..], &["ΟΣ", "ΟΣΑ", "ΟΣ1"][..], &["ΟΑ", "Ο"][..]),
            ("*ΟΣ", "*ος", &[""], &["ΟΣ", "ΑΟΣ"], &["ΟΣΑ"]),
            ("ΑΣΟ*", "ασο*", &["ασο"], &["ΑΣΟ", "ΑΣΟΣ"], &["ΑΣ"]),
            ("Σ*", "σ*", &["σ"], &["Σ", "ΣΑ"], &["ΑΣ"]),
            ("Α?Σ", "α?Σ", &["α"], &["ΑΑΣ", "Α1Σ"], &["ΑΣ"]),
            ("*Σ*Α", "*Σ*α", &[""], &["ΣΑ", "ΑΣ1Α", "ΑΣΑ"], &["ΑΣ"]),
            ("1Σ*", "1σ*", &["1σ"], &["1Σ", "1ΣΑ"], &["ΑΣ"]),
        ] {
            let query = parse(text);
            assert_eq!(query.terms, [name]);
            let [(_, pattern)] = query.patterns.as_slice() else { panic!("expected one pattern") };
            assert_eq!(pattern.leads(), leads, "{text}");
            let finds = |word: &str| Analyzer::Simple.tokens(word).iter().any(|token| pattern.matches(token));
            for word in matched { assert!(finds(word), "{text} and {word}"); }
            for word in refused { assert!(!finds(word), "{text} and {word}"); }
        }
        // A small sigma is written as it stands, and the other analyzers store one form.
        assert_eq!(parse("οσ* ΟΣ*").terms, ["οσ*", "οΣ*"]);
        assert_eq!(Syntax::parse(Analyzer::Standard, "ΟΣ*").unwrap().terms, ["οσ*"]);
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

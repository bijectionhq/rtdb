//! Text analysis shared by full-text search's index and its residual check, so that both see the same tokens.
//! Behavioural spec: dev/doc/fts.allium.

mod stop_words;

use std::borrow::Cow;
use std::fmt::Write;
use arrow_array::{Array, StringArray, builder::StringBuilder};
use unicode_normalization::UnicodeNormalization;
use unicode_segmentation::UnicodeSegmentation;

/// Bumped whenever any analyzer's tokenisation changes, the pinned segmentation, normalization and stemming tables included,
/// so that search files built by an earlier analyzer are never read by a later one.
pub const ANALYZER_VERSION: i32 = 4;

/// The maximum UTF-8 byte length of one token for this analyzer version.
pub const MAX_TOKEN_BYTES: usize = 65_530;

/// A language with a Snowball stemmer and a stop word list.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Language { Dutch, English, French, German, Italian, Portuguese, Spanish }

impl Language {
    fn algorithm(self) -> rust_stemmers::Algorithm {
        use rust_stemmers::Algorithm;
        match self {
            Self::Dutch => Algorithm::Dutch,
            Self::English => Algorithm::English,
            Self::French => Algorithm::French,
            Self::German => Algorithm::German,
            Self::Italian => Algorithm::Italian,
            Self::Portuguese => Algorithm::Portuguese,
            Self::Spanish => Algorithm::Spanish,
        }
    }

    fn stop_words(self) -> &'static [&'static str] {
        match self {
            Self::Dutch => stop_words::DUTCH,
            Self::English => stop_words::ENGLISH,
            Self::French => stop_words::FRENCH,
            Self::German => stop_words::GERMAN,
            Self::Italian => stop_words::ITALIAN,
            Self::Portuguese => stop_words::PORTUGUESE,
            Self::Spanish => stop_words::SPANISH,
        }
    }

    /// The elided article or pronoun a French or Italian word may start with, up to and including its apostrophe.
    fn elisions(self) -> &'static [&'static str] {
        match self {
            Self::French => &["c", "d", "j", "jusqu", "l", "lorsqu", "m", "n", "puisqu", "qu", "quoiqu", "s", "t"],
            Self::Italian => &["agl", "all", "c", "coll", "d", "dagl", "dall", "degl", "dell", "gl", "l", "m", "negl", "nell",
                "pell", "s", "sugl", "sull", "t", "un", "v"],
            _ => &[],
        }
    }

    fn strip_elision(self, word: &str) -> &str {
        let Some(apostrophe) = word.find(['\'', '\u{2019}']) else { return word; };
        if self.elisions().binary_search(&&word[..apostrophe]).is_err() { return word; }
        &word[apostrophe + word[apostrophe..].chars().next().map_or(0, char::len_utf8)..]
    }
}

/// How a search index and the queries against it turn text into tokens.
/// An analyzer is named in its index definition and in each MATCH and SEARCH_SCORE, and is part of its search files' artefact id.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Analyzer {
    /// Runs of alphanumeric characters, lowercased.
    #[default]
    Simple,
    /// Unicode words (UAX #29), NFKC-normalized and case-folded.
    Standard,
    /// Standard tokens with the language's elisions removed, optionally without its stop words, then Snowball-stemmed.
    Language { language: Language, stop_words: bool },
}

const ANALYZERS: [(&str, Analyzer); 16] = {
    use Language::*;
    const fn stemmed(language: Language, stop_words: bool) -> Analyzer { Analyzer::Language { language, stop_words } }
    [
        ("dutch", stemmed(Dutch, false)), ("dutch_stop", stemmed(Dutch, true)),
        ("english", stemmed(English, false)), ("english_stop", stemmed(English, true)),
        ("french", stemmed(French, false)), ("french_stop", stemmed(French, true)),
        ("german", stemmed(German, false)), ("german_stop", stemmed(German, true)),
        ("italian", stemmed(Italian, false)), ("italian_stop", stemmed(Italian, true)),
        ("portuguese", stemmed(Portuguese, false)), ("portuguese_stop", stemmed(Portuguese, true)),
        ("simple", Analyzer::Simple),
        ("spanish", stemmed(Spanish, false)), ("spanish_stop", stemmed(Spanish, true)),
        ("standard", Analyzer::Standard),
    ]
};

impl Analyzer {
    /// The analyzer a definition or query names; names are lowercase and exact.
    pub fn parse(name: &str) -> Option<Self> {
        ANALYZERS.iter().find(|(known, _)| *known == name).map(|&(_, analyzer)| analyzer)
    }

    pub fn require(name: &str) -> rtdb_value::error::Result<Self> {
        Self::parse(name).ok_or_else(|| {
            let names = Self::names().collect::<Vec<_>>().join(", ");
            rtdb_value::error::Anomaly::incorrect(
                "rtdb.search/unknown-analyzer",
                format!("Unknown search analyzer '{name}'; expected one of {names}"),
            )
        })
    }

    pub fn name(self) -> &'static str {
        ANALYZERS.iter().find(|(_, known)| *known == self).map(|&(name, _)| name).expect("every analyzer is named")
    }

    pub fn names() -> impl Iterator<Item = &'static str> { ANALYZERS.iter().map(|&(name, _)| name) }

    fn tokenize(self, text: &str, mut output: impl TokenOutput) {
        match self {
            Self::Simple => simple_tokens(text, output),
            Self::Standard => {
                let mut folded = String::new();
                for word in text.unicode_words() {
                    folded.clear();
                    fold(word, &mut folded);
                    bounded_token(&folded, &mut output);
                }
            }
            Self::Language { language, stop_words } => {
                let stemmer = rust_stemmers::Stemmer::create(language.algorithm());
                let mut folded = String::new();
                for word in text.unicode_words() {
                    folded.clear();
                    fold(word, &mut folded);
                    let word = language.strip_elision(&folded);
                    if word.is_empty() || (stop_words && language.stop_words().binary_search(&word).is_ok()) { continue; }
                    let stemmed: Cow<'_, str> = stemmer.stem(word);
                    bounded_token(&stemmed, &mut output);
                }
            }
        }
    }

    pub fn visit_tokens(self, text: &str, visit: impl FnMut(&str)) {
        self.tokenize(text, TokenVisitor { token: String::new(), visit });
    }

    pub fn tokens(self, text: &str) -> Vec<String> {
        let mut tokens = Vec::new();
        self.visit_tokens(text, |word| tokens.push(word.to_owned()));
        tokens
    }

    pub fn append_tokens(self, text: &str, builder: &mut StringBuilder) {
        self.tokenize(text, builder);
    }

    /// Analyzes a document into an Arrow string vector in token order.
    pub fn analyze(self, text: &str) -> StringArray {
        let mut tokens = StringBuilder::new();
        self.append_tokens(text, &mut tokens);
        tokens.finish()
    }

    pub fn count_tokens(self, text: &str) -> TokenCount {
        let mut count = TokenCount::new();
        self.tokenize(text, &mut count);
        count
    }
}

impl std::fmt::Display for Analyzer {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { formatter.write_str(self.name()) }
}

/// NFKC, then the Unicode lowercase mapping with the full case folding of sharp s and final sigma.
fn fold(word: &str, folded: &mut String) {
    for character in word.nfkc() {
        for lower in character.to_lowercase() {
            match lower {
                'ß' => folded.push_str("ss"),
                'ς' => folded.push('σ'),
                lower => folded.push(lower),
            }
        }
    }
}

/// Splits a token longer than the index's longest token at character boundaries.
fn bounded_token(token: &str, output: &mut impl TokenOutput) {
    let mut length = 0;
    for character in token.chars() {
        if length + character.len_utf8() > MAX_TOKEN_BYTES {
            output.end_token();
            length = 0;
        }
        output.write_char(character).unwrap();
        length += character.len_utf8();
    }
    output.end_token();
}

fn simple_tokens(text: &str, mut output: impl TokenOutput) {
    let words = text.split(|character: char| !character.is_alphanumeric()).filter(|word| !word.is_empty());
    for word in words {
        if word.is_ascii() {
            for token in word.as_bytes().chunks(MAX_TOKEN_BYTES) {
                let mut lowered = [0; 256];
                for chunk in token.chunks(lowered.len()) {
                    for (lower, byte) in lowered.iter_mut().zip(chunk) { *lower = byte.to_ascii_lowercase(); }
                    output.write_str(std::str::from_utf8(&lowered[..chunk.len()]).expect("ASCII word")).unwrap();
                }
                output.end_token();
            }
            continue;
        }

        // Lowercasing capital sigma depends on the surrounding characters in the original word.
        let mut length = 0;
        let mut append = |character: char| {
            if length + character.len_utf8() > MAX_TOKEN_BYTES {
                output.end_token();
                length = 0;
            }
            output.write_char(character).unwrap();
            length += character.len_utf8();
        };
        if word.contains('Σ') {
            word.to_lowercase().chars().for_each(append);
        } else {
            word.chars().flat_map(char::to_lowercase).for_each(&mut append);
        }
        output.end_token();
    }
}

trait TokenOutput: Write {
    fn end_token(&mut self);
}

impl TokenOutput for &mut StringBuilder {
    fn end_token(&mut self) { self.append_value(""); }
}

struct TokenVisitor<F> {
    token: String,
    visit: F,
}

impl<F> Write for TokenVisitor<F> {
    fn write_str(&mut self, text: &str) -> std::fmt::Result {
        self.token.push_str(text);
        Ok(())
    }
}

impl<F: FnMut(&str)> TokenOutput for TokenVisitor<F> {
    fn end_token(&mut self) {
        (self.visit)(&self.token);
        self.token.clear();
    }
}

#[derive(Clone, Copy)]
pub struct TokenCount {
    len: usize,
    bytes: usize,
    byte_capacity: usize,
}

impl TokenCount {
    fn new() -> Self { Self { len: 0, bytes: 0, byte_capacity: 1024 } }

    pub fn len(self) -> usize { self.len }

    pub fn is_empty(self) -> bool { self.len == 0 }

    // Scalar evaluation charges the capacity of the Arrow token vector it used to build.
    pub fn arrow_bytes(self) -> usize {
        let offsets = if self.len < 1025 { 1025 } else { (self.len / 1025 + 1).next_power_of_two() * 1025 };
        std::mem::size_of::<StringArray>() + offsets * std::mem::size_of::<i32>() + self.byte_capacity
    }
}

impl Write for TokenCount {
    fn write_str(&mut self, text: &str) -> std::fmt::Result {
        self.bytes += text.len();
        if self.bytes > self.byte_capacity {
            self.byte_capacity = self.bytes.max(self.byte_capacity * 2);
        }
        Ok(())
    }
}

impl TokenOutput for &mut TokenCount {
    fn end_token(&mut self) { self.len += 1; }
}

struct CountedTokens<'a, F> {
    count: &'a mut TokenCount,
    visitor: TokenVisitor<F>,
}

impl<F> Write for CountedTokens<'_, F> {
    fn write_str(&mut self, text: &str) -> std::fmt::Result {
        self.count.write_str(text)?;
        self.visitor.write_str(text)
    }
}

impl<F: FnMut(&str)> TokenOutput for CountedTokens<'_, F> {
    fn end_token(&mut self) {
        self.count.len += 1;
        self.visitor.end_token();
    }
}

/// A query's distinct terms, in first-occurrence order, and its phrases: runs of terms written between double quotes.
/// A document matches when it holds every term, and every phrase as consecutive tokens; an unclosed quote runs to the end.
/// The query's analyzer tokenises both the query and every document it is tested against.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Query {
    analyzer: Analyzer,
    terms: Vec<String>,
    phrases: Vec<Vec<String>>,
    term_order: Vec<usize>,
}

impl Query {
    /// A query under the simple analyzer.
    pub fn parse(text: &str) -> Self { Self::analyzed(Analyzer::Simple, text) }

    pub fn analyzed(analyzer: Analyzer, text: &str) -> Self {
        let mut terms = Vec::new();
        let mut phrases = Vec::new();
        for (index, part) in text.split('"').enumerate() {
            let words = analyzer.tokens(part);
            for word in &words { if !terms.contains(word) { terms.push(word.clone()); } }
            if index % 2 == 1 && words.len() > 1 { phrases.push(words); }
        }
        let mut term_order: Vec<_> = (0..terms.len()).collect();
        term_order.sort_unstable_by(|&left, &right| terms[left].cmp(&terms[right]));
        Self { analyzer, terms, phrases, term_order }
    }
    pub fn analyzer(&self) -> Analyzer { self.analyzer }
    pub fn terms(&self) -> &[String] { &self.terms }
    pub fn phrases(&self) -> &[Vec<String>] { &self.phrases }
    /// A query with no terms matches nothing.
    pub fn matches(&self, document: &[String]) -> bool {
        self.matches_cells(document.len(), |index| document[index].as_str())
    }

    /// Tests the terms and phrases against an analyzer's Arrow token vector.
    pub fn matches_arrow(&self, document: &StringArray) -> bool {
        self.matches_cells(document.len(), |index| document.value(index))
    }

    pub fn text_terms(&self, text: &str, match_phrases: bool) -> (TokenCount, Vec<u32>, bool) {
        let mut count = TokenCount::new();
        let mut frequencies = vec![0u32; self.terms.len()];
        let mut found = vec![false; if match_phrases { self.phrases.len() } else { 0 }];
        let longest = if match_phrases { self.phrases.iter().map(Vec::len).max().unwrap_or(0) } else { 0 };
        let mut tail = std::collections::VecDeque::with_capacity(longest);
        let visit = |token: &str| {
            let term = self.term_order.binary_search_by(|&index| self.terms[index].as_str().cmp(token))
                .ok().map(|index| self.term_order[index]);
            if let Some(term) = term { frequencies[term] = frequencies[term].wrapping_add(1); }
            if longest == 0 || found.iter().all(|&matched| matched) { return; }
            if tail.len() == longest { tail.pop_front(); }
            tail.push_back(term);
            for (phrase, matched) in self.phrases.iter().zip(&mut found) {
                if !*matched && tail.len() >= phrase.len() {
                    *matched = tail.iter().rev().zip(phrase.iter().rev()).all(|(term, expected)| {
                        term.is_some_and(|term| &self.terms[term] == expected)
                    });
                }
            }
        };
        self.analyzer.tokenize(text, CountedTokens {
            count: &mut count,
            visitor: TokenVisitor { token: String::new(), visit },
        });
        let matched = !frequencies.is_empty() && frequencies.iter().all(|&count| count != 0) && found.into_iter().all(|value| value);
        (count, frequencies, matched)
    }

    pub fn matches_text(&self, text: &str) -> bool { self.text_terms(text, true).2 }

    fn matches_cells<'a>(&self, length: usize, get: impl Fn(usize) -> &'a str) -> bool {
        !self.terms.is_empty() && self.terms.iter().all(|term| (0..length).any(|index| get(index) == term))
            && self.phrases.iter().all(|phrase| {
                length.checked_sub(phrase.len()).is_some_and(|last| {
                    (0..=last).any(|start| phrase.iter().enumerate().all(|(offset, term)| get(start + offset) == term))
                })
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tokens(text: &str) -> Vec<String> { Analyzer::Simple.tokens(text) }
    fn analyze(text: &str) -> StringArray { Analyzer::Simple.analyze(text) }
    fn append_tokens(text: &str, builder: &mut StringBuilder) { Analyzer::Simple.append_tokens(text, builder) }

    fn analyzed(name: &str, text: &str) -> Vec<String> { Analyzer::parse(name).unwrap().tokens(text) }

    #[test]
    fn analyzer_definitions_require_exact_catalog_names() {
        assert_eq!(Analyzer::require("english_stop").unwrap().name(), "english_stop");
        let error = Analyzer::require("English_stop").unwrap_err();
        assert_eq!(error.code, "rtdb.search/unknown-analyzer");
        assert_eq!(
            error.message.as_deref(),
            Some("Unknown search analyzer 'English_stop'; expected one of dutch, dutch_stop, english, english_stop, french, french_stop, german, german_stop, italian, italian_stop, portuguese, portuguese_stop, simple, spanish, spanish_stop, standard"),
        );
    }

    #[test]
    fn analyzer_names_round_trip_and_unknown_names_are_refused() {
        for name in Analyzer::names() { assert_eq!(Analyzer::parse(name).unwrap().name(), name); }
        assert_eq!(Analyzer::default(), Analyzer::Simple);
        assert!(Analyzer::parse("English").is_none());
        assert!(Analyzer::parse("klingon").is_none());
    }

    #[test]
    fn standard_tokens_are_unicode_words_normalized_and_case_folded() {
        assert_eq!(analyzed("standard", "Straße ﬁle ΟΣ don't U.S.A. 3.14 — 🙂"), ["strasse", "file", "οσ", "don't", "u.s.a", "3.14"]);
    }

    #[test]
    fn language_analyzers_stem_and_optionally_drop_stop_words() {
        assert_eq!(analyzed("english", "The runners were running"), ["the", "runner", "were", "run"]);
        assert_eq!(analyzed("english_stop", "The runners were running"), ["runner", "were", "run"]);
        assert_eq!(analyzed("french_stop", "L'homme et les maisons"), ["homm", "maison"]);
        assert_eq!(analyzed("italian", "dell'amica"), ["amic"]);
        assert_eq!(analyzed("german_stop", "Die Häuser und die Bäume"), ["haus", "baum"]);
        for name in Analyzer::names() {
            let analyzer = Analyzer::parse(name).unwrap();
            let query = Query::analyzed(analyzer, "Running HOUSES");
            assert_eq!(query.analyzer(), analyzer);
            assert!(query.matches_text("the houses kept running"), "{name}");
        }
    }

    #[test]
    fn stop_word_lists_are_sorted_and_folded() {
        for language in [Language::Dutch, Language::English, Language::French, Language::German, Language::Italian, Language::Portuguese, Language::Spanish] {
            let words = language.stop_words();
            assert!(words.windows(2).all(|pair| pair[0] < pair[1]), "{language:?}");
            for word in words {
                let mut folded = String::new();
                fold(word, &mut folded);
                assert_eq!(&folded, word);
            }
            assert!(language.elisions().windows(2).all(|pair| pair[0] < pair[1]), "{language:?}");
        }
    }

    #[test]
    fn fts_arrow_streaming_match_preserves_tokens() {
        let query = Query::parse(r#"paid "a a b" "a b" ος"#);
        let cases = [
            String::new(), "paid a a a b ΟΣ".into(), "paid a b a ΟΣ".into(),
            format!("paid a a b ΟΣ {}", "é".repeat(MAX_TOKEN_BYTES)),
            "x ".repeat(1024), "x ".repeat(1025), "x ".repeat(4096),
        ];
        for text in cases {
            let arrow = analyze(&text);
            let (count, _, matched) = query.text_terms(&text, true);
            assert_eq!(count.len(), arrow.len());
            assert_eq!(count.arrow_bytes(), arrow.get_array_memory_size());
            assert_eq!(matched, query.matches_arrow(&arrow));
            assert_eq!(query.text_terms(&text, false).2,
                query.terms().iter().all(|term| arrow.iter().any(|value| value == Some(term.as_str()))));
        }
        assert_eq!(tokens("ΟΣ ΟΣΑ İ"), ["ος", "οσα", "i\u{307}"]);
    }

    #[test]
    fn tokens_split_on_non_alphanumerics_and_lowercase() {
        assert_eq!(tokens("Invoice #42 is OVERDUE—since Ünter-Tag!"), ["invoice", "42", "is", "overdue", "since", "ünter", "tag"]);
        assert!(tokens(" ,;! ").is_empty());
    }

    #[test]
    fn a_word_longer_than_an_index_token_is_split_into_tokens_the_index_holds() {
        let word = "é".repeat(MAX_TOKEN_BYTES);
        let found = tokens(&format!("short {word} tail"));
        assert_eq!(found.len(), 4);
        assert!(found.iter().all(|token| token.len() <= MAX_TOKEN_BYTES && !token.is_empty()));
        assert_eq!(found[1..3].concat(), word);
        assert!(Query::parse(&word).matches(&found), "the word still matches itself");
    }

    #[test]
    fn both_token_sinks_preserve_contextual_case_and_token_boundaries() {
        let mut input = format!("AΑΣ ΑΣΑ ΑΣ1Σ İI ß Å {}{} ", "Z".repeat(MAX_TOKEN_BYTES + 1), "É");
        input.push_str(&"İ".repeat(MAX_TOKEN_BYTES / 3 + 2));
        let mut expected = Vec::new();
        for word in input.split(|character: char| !character.is_alphanumeric()).filter(|word| !word.is_empty()) {
            let mut token = String::new();
            for ch in word.to_lowercase().chars() {
                if token.len() + ch.len_utf8() > MAX_TOKEN_BYTES { expected.push(std::mem::take(&mut token)); }
                token.push(ch);
            }
            expected.push(token);
        }
        assert_eq!(tokens(&input), expected);
        let mut builder = StringBuilder::new();
        builder.append_value("before");
        append_tokens(&input, &mut builder);
        append_tokens("AFTER", &mut builder);
        let array = builder.finish();
        assert!(array.iter().flatten().eq(["before"].into_iter().chain(expected.iter().map(String::as_str)).chain(["after"])));
    }

    #[test]
    fn a_query_matches_documents_holding_all_of_its_terms() {
        let query = Query::parse("Overdue invoice overdue");
        assert_eq!(query.terms(), ["overdue", "invoice"]);
        assert!(query.matches(&tokens("The invoice is overdue")));
        assert!(!query.matches(&tokens("The invoice is paid")));
        assert!(!Query::parse("!!").matches(&tokens("anything")));
    }

    #[test]
    fn a_phrase_matches_only_its_terms_in_order_and_side_by_side() {
        let query = Query::parse(r#"paid "overdue invoice""#);
        assert_eq!(query.terms(), ["paid", "overdue", "invoice"]);
        assert_eq!(query.phrases(), [vec!["overdue".to_string(), "invoice".to_string()]]);
        assert!(query.matches(&tokens("The overdue invoice was paid")));
        assert!(!query.matches(&tokens("The invoice was overdue and paid")));
        assert!(!query.matches(&tokens("An overdue, unpaid invoice")));
        assert!(Query::parse(r#""overdue""#).phrases().is_empty(), "a one-word phrase is a term");
        assert_eq!(Query::parse(r#"a "b c"#).phrases(), [vec!["b".to_string(), "c".to_string()]]);
    }
}

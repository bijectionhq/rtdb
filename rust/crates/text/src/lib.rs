//! Text analysis shared by full-text search's index and its residual check, so that both see the same tokens.
//! Behavioural spec: dev/doc/fts.allium.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

mod letters;
mod stop_words;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod text_step;
pub mod errors;
pub mod query;
pub mod score;
pub mod spec;

use std::borrow::Cow;
use text_step::Folded;
use unicode_normalization::UnicodeNormalization;
use unicode_segmentation::UnicodeSegmentation;

/// Bumped whenever any analyzer's tokenisation changes, the pinned letter, segmentation, normalization and stemming tables
/// included, so that search files built by an earlier analyzer are never read by a later one.
pub const ANALYZER_VERSION: i32 = 4;

/// The analyzers of all builds whose databases this one opens: the version of each and, where it named them, the Unicode
/// tables of the standard library that it took its letters from. A log record names its text statistics by the analyzer of the build that wrote it, so a
/// version that is raised stays here.
pub const KNOWN_ANALYZERS: [(i32, Option<[u8; 3]>); 2] = [(4, None), (4, Some([18, 0, 0]))];

/// The maximum UTF-8 byte length of one token for this analyzer version.
pub const MAX_TOKEN_BYTES: usize = text_step::TOKEN_BYTES;

/// A language with a Snowball stemmer and a stop word list.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Language { Dutch, English, French, German, Italian, Portuguese, Spanish }

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec(out => ensures
    language is Dutch ==> out == values.0,
    language is English ==> out == values.1,
    language is French ==> out == values.2,
    language is German ==> out == values.3,
    language is Italian ==> out == values.4,
    language is Portuguese ==> out == values.5,
    language is Spanish ==> out == values.6,
))]
fn language_value<T>(language: Language, values: (T, T, T, T, T, T, T)) -> T {
    match language {
        Language::Dutch => values.0,
        Language::English => values.1,
        Language::French => values.2,
        Language::German => values.3,
        Language::Italian => values.4,
        Language::Portuguese => values.5,
        Language::Spanish => values.6,
    }
}

impl Language {
    fn algorithm(self) -> rust_stemmers::Algorithm {
        use rust_stemmers::Algorithm;
        language_value(self, (
            Algorithm::Dutch, Algorithm::English, Algorithm::French, Algorithm::German,
            Algorithm::Italian, Algorithm::Portuguese, Algorithm::Spanish,
        ))
    }

    fn stop_words(self) -> &'static [&'static str] {
        language_value(self, (
            stop_words::DUTCH, stop_words::ENGLISH, stop_words::FRENCH, stop_words::GERMAN,
            stop_words::ITALIAN, stop_words::PORTUGUESE, stop_words::SPANISH,
        ))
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

    fn listed(self, word: &str, enabled: bool) -> bool {
        enabled && self.stop_words().binary_search(&word).is_ok()
    }

    fn strip_elision(self, word: &str) -> &str {
        let Some((elision, rest)) = word.split_once(|character: char| text_step::is_apostrophe(u32::from(character))) else { return word; };
        if self.elisions().binary_search(&elision).is_ok() { rest } else { word }
    }
}

/// How a search index and the queries against it turn text into tokens.
/// An analyzer is named in its index definition and in each MATCH and SEARCH_SCORE, and is part of its search files' artefact id.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Analyzer {
    /// Runs of alphanumeric characters, lowercased.
    #[default]
    Simple,
    /// Unicode words (UAX #29), NFKC-normalized and case-folded.
    Standard,
    /// Standard tokens with the language's elisions removed, optionally without its stop words, then Snowball-stemmed.
    Language { language: Language, stop_words: bool },
}

#[allow(clippy::indexing_slicing, reason = "The constant check visits each catalog name within the table.")]
const ANALYZERS: [(&str, Analyzer); 16] = {
    use Language::*;
    const fn stemmed(language: Language, stop_words: bool) -> Analyzer { Analyzer::Language { language, stop_words } }
    let names = [
        ("dutch", stemmed(Dutch, false)), ("dutch_stop", stemmed(Dutch, true)),
        ("english", stemmed(English, false)), ("english_stop", stemmed(English, true)),
        ("french", stemmed(French, false)), ("french_stop", stemmed(French, true)),
        ("german", stemmed(German, false)), ("german_stop", stemmed(German, true)),
        ("italian", stemmed(Italian, false)), ("italian_stop", stemmed(Italian, true)),
        ("portuguese", stemmed(Portuguese, false)), ("portuguese_stop", stemmed(Portuguese, true)),
        ("simple", Analyzer::Simple),
        ("spanish", stemmed(Spanish, false)), ("spanish_stop", stemmed(Spanish, true)),
        ("standard", Analyzer::Standard),
    ];
    let mut at = 0;
    while at < names.len() {
        assert!(names[at].0.len() <= u8::MAX as usize);
        at += 1;
    }
    names
};

impl Analyzer {
    /// The analyzer a definition or query names; names are lowercase and exact.
    pub fn parse(name: &str) -> Option<Self> {
        ANALYZERS.iter().find(|(known, _)| *known == name).map(|&(_, analyzer)| analyzer)
    }

    pub fn require(name: &str) -> rtdb_value::error::Result<Self> {
        Self::parse(name).ok_or_else(|| {
            let names = Self::names().collect::<Vec<_>>().join(", ");
            rtdb_value::error::Anomaly::from_code(crate::errors::UNKNOWN_ANALYZER, format!("Unknown search analyzer '{name}'; expected one of {names}"))
        })
    }

    #[allow(clippy::expect_used, reason = "`ANALYZERS` lists every variant with every language, so each analyzer has a name.")]
    pub fn name(self) -> &'static str {
        ANALYZERS.iter().find(|(_, known)| *known == self).map(|&(name, _)| name).expect("every analyzer is named")
    }

    pub fn names() -> impl Iterator<Item = &'static str> { ANALYZERS.iter().map(|&(name, _)| name) }

    fn tokenize(self, text: &str, mut output: impl TokenOutput) {
        match self {
            Self::Simple => simple_tokens(text, output),
            Self::Standard => folded_words(text, |word| bounded_token(word, &mut output)),
            Self::Language { language, stop_words } => {
                let stemmer = rust_stemmers::Stemmer::create(language.algorithm());
                folded_words(text, |word| {
                    let word = language.strip_elision(word);
                    let listed = language.listed(word, stop_words);
                    if text_step::gives_none(word.is_empty(), stop_words, listed) { return; }
                    let stemmed: Cow<'_, str> = stemmer.stem(word);
                    bounded_token(&stemmed, &mut output);
                });
            }
        }
    }

    pub fn visit_tokens(self, text: &str, visit: impl FnMut(&str)) {
        self.tokenize(text, TokenVisitor { token: String::new(), visit });
    }

    pub fn visit_counted_tokens(self, text: &str, mut visit: impl FnMut(&str)) -> TokenCount {
        let mut count = TokenCount::new();
        self.visit_tokens(text, |token| {
            count.len = text_step::counted(count.len);
            visit(token);
        });
        count
    }

    pub fn tokens(self, text: &str) -> Vec<String> {
        let mut tokens = Vec::new();
        self.visit_tokens(text, |word| tokens.push(word.to_owned()));
        tokens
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

fn folded_words(text: &str, mut emit: impl FnMut(&str)) {
    let mut folded = String::new();
    for word in text.unicode_words() {
        // Segmentation is unchanged. NFKC leaves ASCII intact and its only fold is lowercase.
        if word.is_ascii() {
            emit(lowercase_ascii(word, &mut folded));
            continue;
        }
        folded.clear();
        fold(word, &mut folded);
        emit(&folded);
    }
}

fn lowercase_ascii<'a>(word: &'a str, scratch: &'a mut String) -> &'a str {
    if !word.bytes().any(text_step::ascii_capital) { return word; }
    scratch.clear();
    scratch.push_str(word);
    scratch.make_ascii_lowercase();
    scratch
}

/// NFKC, then the Unicode lowercase mapping with the full case folding of sharp s and final sigma.
fn fold(word: &str, folded: &mut String) {
    for character in word.nfkc() {
        for lower in letters::lowercase(character) {
            match text_step::folded(u32::from(lower)) {
                Folded::DoubleS => folded.push_str("ss"),
                Folded::Sigma => folded.push('σ'),
                Folded::Same => folded.push(lower),
            }
        }
    }
}

/// Splits a token longer than the index's longest token at character boundaries.
fn bounded_token(token: &str, output: &mut impl TokenOutput) {
    if token.len() <= MAX_TOKEN_BYTES {
        output.token(token);
        return;
    }
    let mut length = 0;
    for character in token.chars() {
        append_letter(output, &mut length, character);
    }
    output.end_token();
}

fn append_letter(output: &mut impl TokenOutput, length: &mut usize, character: char) {
    let (ends, longer) = text_step::placed(*length, character.len_utf8());
    if ends { output.end_token(); }
    output.push(character);
    *length = longer;
}

fn simple_tokens(text: &str, mut output: impl TokenOutput) {
    let words = text.split(|character: char| !letters::is_alphanumeric(character)).filter(|word| !word.is_empty());
    for word in words {
        if word.is_ascii() {
            ascii_tokens(word, &mut output);
            continue;
        }

        // Lowercasing capital sigma depends on the surrounding characters in the original word.
        let mut length = 0;
        letters::lowercase_word(word, |ch| append_letter(&mut output, &mut length, ch));
        output.end_token();
    }
}

/// Lowercasing preserves ASCII lengths, so a counter needs only the cuts.
fn ascii_tokens(word: &str, output: &mut impl TokenOutput) {
    let mut rest = word;
    while text_step::has_rest(rest.len()) {
        // Every offset in an ASCII word is a character boundary, so there is always a split.
        let (token, after) = rest.split_at_checked(text_step::ascii_token(rest.len())).unwrap_or((rest, ""));
        output.ascii_token(token);
        rest = after;
    }
}

trait TokenOutput {
    fn token(&mut self, token: &str);
    fn ascii_token(&mut self, word: &str);

    fn push(&mut self, character: char);
    fn end_token(&mut self);
}

struct TokenVisitor<F> {
    token: String,
    visit: F,
}

impl<F: FnMut(&str)> TokenOutput for TokenVisitor<F> {
    fn token(&mut self, token: &str) { (self.visit)(token); }

    fn ascii_token(&mut self, word: &str) {
        (self.visit)(lowercase_ascii(word, &mut self.token));
        self.token.clear();
    }

    fn push(&mut self, character: char) { self.token.push(character); }

    fn end_token(&mut self) {
        (self.visit)(&self.token);
        self.token.clear();
    }
}

#[derive(Clone, Copy)]
pub struct TokenCount {
    len: usize,
}

impl TokenCount {
    fn new() -> Self { Self { len: 0 } }

    pub fn len(self) -> usize { self.len }

    pub fn is_empty(self) -> bool { text_step::none_counted(self.len) }
}

impl TokenOutput for &mut TokenCount {
    fn token(&mut self, _token: &str) { self.end_token(); }
    fn ascii_token(&mut self, _word: &str) { self.end_token(); }
    fn push(&mut self, _character: char) {}

    fn end_token(&mut self) { self.len = text_step::counted(self.len); }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tokens(text: &str) -> Vec<String> { Analyzer::Simple.tokens(text) }

    fn analyzed(name: &str, text: &str) -> Vec<String> { Analyzer::parse(name).unwrap().tokens(text) }

    #[test]
    fn analyzer_definitions_require_exact_catalog_names() {
        assert_eq!(Analyzer::require("english_stop").unwrap().name(), "english_stop");
        let error = Analyzer::require("English_stop").unwrap_err();
        assert_eq!(error.code.name, "rtdb.search/unknown-analyzer");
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
    }

    #[test]
    fn a_version_that_is_raised_stays_among_the_known_analyzers() {
        let versions: Vec<_> = KNOWN_ANALYZERS.iter().map(|(version, _)| *version).collect();
        assert!((4..ANALYZER_VERSION).all(|version| versions.contains(&version)));
        assert!(versions.iter().all(|version| *version <= ANALYZER_VERSION));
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
    fn tokens_split_on_non_alphanumerics_and_lowercase() {
        assert_eq!(tokens("Invoice #42 is OVERDUE—since Ünter-Tag!"), ["invoice", "42", "is", "overdue", "since", "ünter", "tag"]);
        assert_eq!(tokens("ΟΣ ΟΣΑ İ"), ["ος", "οσα", "i\u{307}"]);
        assert!(tokens(" ,;! ").is_empty());
    }

    #[test]
    fn unchanged_ascii_tokens_borrow_the_input_across_case_and_script_changes() {
        let input = "FIRST lower ÉTÉ again";
        for analyzer in [Analyzer::Simple, Analyzer::Standard] {
            let mut found = Vec::new();
            let count = analyzer.visit_counted_tokens(input, |token| {
                if matches!(token, "lower" | "again") {
                    assert_eq!(token.as_ptr(), input[input.find(token).unwrap()..].as_ptr());
                }
                found.push(token.to_owned());
            });
            assert_eq!(found, ["first", "lower", "été", "again"]);
            assert_eq!(count.len(), found.len());
            assert_eq!(analyzer.count_tokens(input).len(), found.len());
        }
    }

    #[test]
    fn only_ascii_capitals_need_the_scratch_buffer() {
        let mut scratch = String::new();
        for byte in 0..=127u8 {
            let word = char::from(byte).to_string();
            let folded = lowercase_ascii(&word, &mut scratch);
            assert_eq!(folded, word.to_ascii_lowercase());
            assert_eq!(folded.as_ptr() == word.as_ptr(), !byte.is_ascii_uppercase());
        }
    }

    #[test]
    fn ascii_folding_matches_the_pinned_unicode_mapping() {
        let mut scratch = String::new();
        for byte in 0..=127u8 {
            let word = format!("A{}z", char::from(byte));
            let mut expected = String::new();
            fold(&word, &mut expected);
            assert_eq!(lowercase_ascii(&word, &mut scratch), expected);
        }
    }

    #[test]
    fn both_analyzers_split_at_the_byte_limit_without_dropping_the_next_word() {
        for length in [MAX_TOKEN_BYTES - 1, MAX_TOKEN_BYTES, MAX_TOKEN_BYTES + 1, 2 * MAX_TOKEN_BYTES] {
            let word = "A".repeat(length);
            let input = format!("{word} B");
            let mut expected = vec!["a".repeat(length.min(MAX_TOKEN_BYTES))];
            if length > MAX_TOKEN_BYTES { expected.push("a".repeat(length - MAX_TOKEN_BYTES)); }
            expected.push("b".into());
            for analyzer in [Analyzer::Simple, Analyzer::Standard] {
                assert_eq!(analyzer.tokens(&input), expected);
                assert_eq!(analyzer.count_tokens(&input).len(), expected.len());
            }
        }
    }

    #[test]
    fn a_word_longer_than_an_index_token_is_split_into_tokens_the_index_holds() {
        let word = "é".repeat(MAX_TOKEN_BYTES);
        let found = tokens(&format!("short {word} tail"));
        assert_eq!(found.len(), 4);
        assert!(found.iter().all(|token| token.len() <= MAX_TOKEN_BYTES && !token.is_empty()));
        assert_eq!(found[1..3].concat(), word);
    }

    #[test]
    fn both_token_sinks_preserve_contextual_case_and_token_boundaries() {
        let mut input = format!("AΑΣ ΑΣΑ ΑΣ1Σ İI ß Å {}{} ", "Z".repeat(MAX_TOKEN_BYTES + 1), "É");
        input.push_str(&"İ".repeat(MAX_TOKEN_BYTES / 3 + 2));
        let mut expected = Vec::new();
        for word in input.split(|character: char| !letters::is_alphanumeric(character)).filter(|word| !word.is_empty()) {
            let mut token = String::new();
            letters::lowercase_word(word, |ch| {
                if token.len() + ch.len_utf8() > MAX_TOKEN_BYTES { expected.push(std::mem::take(&mut token)); }
                token.push(ch);
            });
            expected.push(token);
        }
        assert_eq!(tokens(&input), expected);
        assert_eq!(Analyzer::Simple.count_tokens(&input).len(), expected.len());
    }
}

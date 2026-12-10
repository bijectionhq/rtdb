pub mod syntax;

use arrow_array::{Array, StringArray};
use crate::{Analyzer, TokenCount};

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
        let mut frequencies = vec![0u32; self.terms.len()];
        let mut found = vec![false; if match_phrases { self.phrases.len() } else { 0 }];
        let longest = if match_phrases { self.phrases.iter().map(Vec::len).max().unwrap_or(0) } else { 0 };
        let mut tail = std::collections::VecDeque::with_capacity(longest);
        let count = self.analyzer.visit_counted_tokens(text, |token| {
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
    use crate::MAX_TOKEN_BYTES;

    fn tokens(text: &str) -> Vec<String> { Analyzer::Simple.tokens(text) }
    fn analyze(text: &str) -> StringArray { Analyzer::Simple.analyze(text) }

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
    }

    #[test]
    fn every_analyzer_matches_stemmed_and_folded_queries() {
        for name in Analyzer::names() {
            let analyzer = Analyzer::parse(name).unwrap();
            let query = Query::analyzed(analyzer, "Running HOUSES");
            assert_eq!(query.analyzer(), analyzer);
            assert!(query.matches_text("the houses kept running"), "{name}");
        }
    }

    #[test]
    fn split_long_word_still_matches_itself() {
        let word = "é".repeat(MAX_TOKEN_BYTES);
        let found = tokens(&format!("short {word} tail"));
        assert!(Query::parse(&word).matches(&found));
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

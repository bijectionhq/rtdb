//! Text query matching shared by predicates and ranked reads.

mod syntax;

use std::collections::VecDeque;

use rtdb_value::error::Result;

use crate::Analyzer;
use syntax::Syntax;

/// A parsed query. Analyzed operands keep their first-occurrence order.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Query {
    analyzer: Analyzer,
    syntax: Syntax,
    exact: Vec<usize>,
}

impl Query {
    pub fn parse(text: &str) -> Result<Self> { Self::analyzed(Analyzer::Simple, text) }

    pub fn analyzed(analyzer: Analyzer, text: &str) -> Result<Self> {
        let syntax = Syntax::parse(analyzer, text)?;
        let mut exact: Vec<_> = (0..syntax.terms.len())
            .filter(|index| !syntax.patterns.iter().any(|(pattern, _)| pattern == index))
            .collect();
        exact.sort_unstable_by(|&left, &right| syntax.terms[left].cmp(&syntax.terms[right]));
        Ok(Self { analyzer, syntax, exact })
    }

    pub fn analyzer(&self) -> Analyzer { self.analyzer }

    pub fn is_empty(&self) -> bool { self.syntax.expr.is_none() }

    pub fn terms(&self) -> &[String] { &self.syntax.terms }

    fn phrases(&self) -> &[Vec<usize>] { &self.syntax.phrases }

    pub fn scores_term(&self, index: usize) -> bool { self.syntax.scoring[index] }

    pub fn has_patterns(&self) -> bool { !self.syntax.patterns.is_empty() }

    pub fn literal_terms(&self) -> impl Iterator<Item = (&str, bool)> {
        self.terms().iter().enumerate()
            .filter(|(index, _)| !self.syntax.patterns.iter().any(|(pattern, _)| pattern == index))
            .map(|(index, term)| (term.as_str(), self.scores_term(index)))
    }

    /// The dictionary prefixes that can introduce a matching token.
    pub fn pattern_prefixes(&self) -> impl Iterator<Item = &str> {
        self.syntax.patterns.iter().map(|(index, pattern)| match pattern {
            syntax::Pattern::Wildcard(_) => self.terms()[*index].split(['*', '?']).next().unwrap_or_default(),
            syntax::Pattern::Fuzzy(..) => "",
        })
    }

    /// Whether a token matches a pattern and, if so, contributes to the score.
    pub fn pattern_match(&self, token: &str) -> Option<bool> {
        self.syntax.patterns.iter().filter(|(_, pattern)| pattern.matches(token))
            .map(|(term, _)| self.scores_term(*term)).reduce(|left, right| left || right)
    }

    /// Whether rows with no posting for any operand are candidate matches.
    pub fn matches_without_terms(&self) -> bool {
        self.syntax.expr.as_ref().is_some_and(|expr| {
            expr.matches(&[0; syntax::MAX_CLAUSES], &[false; syntax::MAX_CLAUSES])
        })
    }

    /// The SQL posting intersection can answer exact conjunctions and phrases.
    pub fn supports_postings_intersection(&self) -> bool {
        !self.has_patterns() && self.syntax.expr.as_ref().is_none_or(syntax::Expr::requires_all_terms)
    }

    pub(crate) fn exact_operand(&self, token: &str) -> Option<usize> {
        self.exact.binary_search_by(|&index| self.syntax.terms[index].as_str().cmp(token))
            .ok().map(|position| self.exact[position])
    }

    fn operands(&self, token: &str, exact: Option<usize>, mut visit: impl FnMut(usize)) {
        if let Some(term) = exact {
            visit(term);
        }
        for (index, pattern) in &self.syntax.patterns {
            if pattern.matches(token) {
                visit(*index);
            }
        }
    }

    pub(crate) fn scores_token(&self, token: &str) -> bool {
        self.exact_operand(token).is_some_and(|term| self.scores_term(term))
            || self.pattern_match(token).unwrap_or_default()
    }

    pub fn term_frequencies(&self, text: &str) -> Vec<u32> {
        let mut frequencies = vec![0u32; self.terms().len()];
        self.analyzer.visit_tokens(text, |token| {
            self.operands(token, self.exact_operand(token), |term| {
                frequencies[term] = frequencies[term].saturating_add(1);
            });
        });
        frequencies
    }

    /// Match using the sorted positions of each analyzed operand, in query-term order.
    /// The caller supplies an empty slice for an absent operand.
    pub fn matches_positioned<'a>(&self, positions: impl Fn(usize) -> &'a [u32]) -> bool {
        let Some(expr) = &self.syntax.expr else { return false; };
        let mut frequencies = [0; syntax::MAX_CLAUSES];
        for (term, frequency) in frequencies.iter_mut().take(self.terms().len()).enumerate() {
            *frequency = u32::from(!positions(term).is_empty());
        }
        let mut found = [false; syntax::MAX_CLAUSES];
        for (phrase, matched) in self.phrases().iter().zip(&mut found) {
            let (first, rest) = phrase.split_first().expect("parsed phrases have at least two terms");
            *matched = positions(*first).iter().any(|&start| {
                rest.iter().enumerate().all(|(offset, &term)| {
                    start.checked_add((offset + 1) as u32)
                        .is_some_and(|expected| positions(term).binary_search(&expected).is_ok())
                })
            });
        }
        expr.matches(&frequencies, &found)
    }

    pub fn matches_text(&self, text: &str) -> bool {
        self.matches_document(|visit| self.analyzer.visit_tokens(text, visit))
    }

    pub fn matches(&self, document: &[String]) -> bool {
        self.matches_document(|visit| document.iter().for_each(|token| visit(token)))
    }

    #[cfg(feature = "arrow")]
    pub fn matches_arrow(&self, document: &arrow_array::StringArray) -> bool {
        self.matches_document(|visit| {
            for token in document.iter() {
                visit(token.unwrap_or_default());
            }
        })
    }

    fn matches_document(&self, visit: impl FnOnce(&mut dyn FnMut(&str))) -> bool {
        let Some(expr) = &self.syntax.expr else { return false; };
        let mut frequencies = vec![0u32; self.terms().len()];
        let mut found = vec![false; self.phrases().len()];
        let longest = self.phrases().iter().map(Vec::len).max().unwrap_or(0);
        let mut tail = VecDeque::with_capacity(longest);

        visit(&mut |token| {
            let exact = self.exact_operand(token);
            self.operands(token, exact, |term| frequencies[term] = 1);
            if longest == 0 || found.iter().all(|&matched| matched) { return; }
            if tail.len() == longest { tail.pop_front(); }
            tail.push_back(exact);
            for (phrase, matched) in self.phrases().iter().zip(&mut found) {
                if !*matched && tail.len() >= phrase.len() {
                    *matched = tail.iter().rev().zip(phrase.iter().rev())
                        .all(|(&term, &expected)| term == Some(expected));
                }
            }
        });
        expr.matches(&frequencies, &found)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::MAX_TOKEN_BYTES;
    #[cfg(feature = "arrow")]
    use arrow_array::Array;

    fn tokens(text: &str) -> Vec<String> { Analyzer::Simple.tokens(text) }
    #[cfg(feature = "arrow")]
    fn analyze(text: &str) -> StringArray { Analyzer::Simple.analyze(text) }

    #[cfg(feature = "arrow")]
    #[test]
    fn fts_arrow_streaming_match_preserves_tokens() {
        let query = Query::parse(r#"paid "a a b" "a b" ος"#).unwrap();
        let cases = [
            String::new(), "paid a a a b ΟΣ".into(), "paid a b a ΟΣ".into(),
            format!("paid a a b ΟΣ {}", "é".repeat(MAX_TOKEN_BYTES)),
            "x ".repeat(1024), "x ".repeat(1025), "x ".repeat(4096),
        ];
        for text in cases {
            let arrow = analyze(&text);
            let count = Analyzer::Simple.count_tokens(&text);
            assert_eq!(count.len(), arrow.len());
            assert_eq!(count.arrow_bytes(), arrow.get_array_memory_size());
            assert_eq!(query.matches_text(&text), query.matches_arrow(&arrow));
        }
    }

    #[test]
    fn every_analyzer_matches_stemmed_and_folded_queries() {
        for name in Analyzer::names() {
            let analyzer = Analyzer::parse(name).unwrap();
            let query = Query::analyzed(analyzer, "Running HOUSES").unwrap();
            assert_eq!(query.analyzer(), analyzer);
            assert!(query.matches_text("the houses kept running"), "{name}");
        }
    }

    #[test]
    fn split_long_word_still_matches_itself() {
        let word = "é".repeat(MAX_TOKEN_BYTES);
        let found = tokens(&format!("short {word} tail"));
        assert!(Query::parse(&word).unwrap().matches(&found));
    }

    #[test]
    fn a_query_matches_documents_holding_all_of_its_terms() {
        let query = Query::parse("Overdue invoice overdue").unwrap();
        assert_eq!(query.terms(), ["overdue", "invoice"]);
        assert!(query.matches(&tokens("The invoice is overdue")));
        assert!(!query.matches(&tokens("The invoice is paid")));
        assert!(!Query::parse("!!").unwrap().matches(&tokens("anything")));
    }

    #[test]
    fn posting_positions_and_analyzed_rows_agree_on_phrases() {
        let query = Query::parse(r#""red red fox" OR dog AND NOT paid"#).unwrap();
        for document in ["red red fox", "red fox red", "dog", "dog paid", "red red fox paid", "fox"] {
            let mut offsets = vec![Vec::new(); query.terms().len()];
            for (position, token) in tokens(document).iter().enumerate() {
                if let Some(term) = query.exact_operand(token) {
                    offsets[term].push(position as u32);
                }
            }
            assert_eq!(query.matches_positioned(|term| &offsets[term]), query.matches_text(document), "{document}");
        }
    }

    #[test]
    fn a_phrase_matches_only_its_terms_in_order_and_side_by_side() {
        let query = Query::parse(r#"paid "overdue invoice""#).unwrap();
        assert_eq!(query.terms(), ["paid", "overdue", "invoice"]);
        assert_eq!(query.phrases(), [vec![1, 2]]);
        assert!(query.matches(&tokens("The overdue invoice was paid")));
        assert!(!query.matches(&tokens("The invoice was overdue and paid")));
        assert!(!query.matches(&tokens("An overdue, unpaid invoice")));
        assert!(Query::parse(r#""overdue""#).unwrap().phrases().is_empty(), "a one-word phrase is a term");
        assert!(Query::parse(r#"a "b c"#).is_err());
    }
}

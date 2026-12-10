//! BM25 scoring of documents for an analyzed query, under unit or corpus statistics (Pass K §3 Q5).
//! The weights and the window bound are in [`weights`].

use std::{collections::BTreeMap, sync::Arc};

#[cfg(feature = "arrow")]
use arrow_array::{Array, StringArray};

use crate::query::Query;
use self::weights::{Weights, idf};

pub mod epoch;
pub mod stability;
pub mod weights;

pub use weights::{Corpus, Statistics, stored_length};

/// BM25 parameters fixed once for the scan and the SQL expressions that score its rows.
pub struct Scorer {
    query: Query,
    weights: Weights,
    expanded_idfs: Option<BTreeMap<String, f64>>,
}

impl Scorer {
    pub fn new(query: Query, statistics: Statistics<'_>) -> Self {
        let mut weights = Weights::new(query.terms(), statistics);
        for term in 0..query.terms().len() {
            if !query.scores_term(term) {
                weights.exclude(term);
            }
        }
        let expanded_idfs = match statistics {
            Statistics::Corpus(corpus) if query.has_patterns() => Some(corpus.frequencies.iter()
                .filter(|(token, _)| corpus.documents != 0 && query.scores_token(token))
                .map(|(token, &df)| (token.clone(), idf(i128::from(corpus.documents), i128::from(df))))
                .collect()),
            _ => None,
        };
        Self { query, weights, expanded_idfs }
    }

    pub fn query(&self) -> &Query { &self.query }

    pub fn uses_length_normalization(&self) -> bool { self.weights.uses_length_normalization() }

    pub fn uses_unit_term_scores(&self) -> bool { self.weights.uses_unit_term_scores() }

    /// The document's score from its stored length and frequencies in exact query-term order.
    pub fn score(&self, frequencies: &[u32], length: u32) -> f64 { self.weights.score(frequencies, length) }

    /// The contribution of one term at its index in exact query-term order.
    pub fn term_score(&self, term: usize, frequency: u32, length: u32) -> f64 {
        self.weights.term_score(term, frequency, length)
    }

    pub fn bm25(&self, document: &[String]) -> f64 {
        self.score_document(|visit| {
            document.iter().for_each(|token| visit(token));
            document.len()
        })
    }

    /// Scores an analyzer's Arrow token vector.
    #[cfg(feature = "arrow")]
    pub fn bm25_arrow(&self, document: &StringArray) -> f64 {
        self.score_document(|visit| {
            document.iter().flatten().for_each(visit);
            document.len()
        })
    }

    pub fn bm25_text(&self, text: &str) -> f64 {
        self.score_document(|visit| self.query.analyzer().visit_counted_tokens(text, visit).len())
    }

    fn score_document(&self, visit: impl FnOnce(&mut dyn FnMut(&str)) -> usize) -> f64 {
        if self.query.has_patterns() {
            let mut matched = BTreeMap::<String, u32>::new();
            let length = stored_length(visit(&mut |token| {
                if let Some(tf) = matched.get_mut(token) {
                    *tf = tf.saturating_add(1);
                } else if self.query.scores_token(token) {
                    matched.insert(token.to_owned(), 1);
                }
            }));
            matched.into_iter().map(|(token, tf)| {
                let idf = self.expanded_idfs.as_ref().map_or(1.0, |terms| terms.get(&token).copied().unwrap_or_default());
                self.weights.score_with_idf(idf, tf, length)
            }).sum()
        } else {
            let mut frequencies = vec![0u32; self.query.terms().len()];
            let length = stored_length(visit(&mut |token| {
                if let Some(term) = self.query.exact_operand(token) {
                    frequencies[term] = frequencies[term].saturating_add(1);
                }
            }));
            self.score(&frequencies, length)
        }
    }

    pub fn for_ranking(self: &Arc<Self>) -> Option<RankScorer> {
        (self.query.supports_postings_intersection() && self.weights.admits_ranking())
            .then(|| RankScorer(Arc::clone(self)))
    }
}

/// A scorer whose weights are in the domain of the window bound.
#[derive(Clone)]
pub struct RankScorer(Arc<Scorer>);

impl RankScorer {
    pub fn scorer(&self) -> &Arc<Scorer> { &self.0 }

    /// The padded per-term window bound; see [`Weights::term_bound`].
    pub fn term_bound(&self, term: usize, maximum_frequency: u32, minimum_length: u32) -> f64 {
        self.0.weights.term_bound(term, maximum_frequency, minimum_length)
    }
}

/// BM25 of a document's tokens for a query under explicit or unit statistics.
pub fn bm25(query: &Query, document: &[String], statistics: Statistics<'_>) -> f64 {
    Scorer::new(query.clone(), statistics).bm25(document)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use crate::Analyzer;
    #[cfg(feature = "arrow")]
    use crate::MAX_TOKEN_BYTES;

    use super::*;

    fn tokens(text: &str) -> Vec<String> { Analyzer::Simple.tokens(text) }

    #[test]
    fn bm25_favours_rarer_terms_and_shorter_documents() {
        let corpus = Corpus { documents: 100, tokens: 1000, frequencies: BTreeMap::from([("common".into(), 90), ("rare".into(), 2)]) };
        let query = Query::parse("common rare").unwrap();
        let rare = bm25(&query, &tokens("rare words here"), Statistics::Corpus(&corpus));
        let common = bm25(&query, &tokens("common words here"), Statistics::Corpus(&corpus));
        assert!(rare > common, "{rare} > {common}");
        let short = bm25(&Query::parse("rare").unwrap(), &tokens("rare"), Statistics::Corpus(&corpus));
        let long = bm25(&Query::parse("rare").unwrap(), &tokens("rare a b c d e f g h i j k l m n o p q r s t"), Statistics::Corpus(&corpus));
        assert!(short > long);
        assert_eq!(bm25(&query, &tokens("nothing"), Statistics::Corpus(&corpus)), 0.0);
        assert!(bm25(&query, &tokens("rare"), Statistics::Unit) > 0.0);
    }

    #[test]
    fn typed_corpus_and_sql_scoring_are_bit_identical_for_the_same_statistics() {
        use super::stability::TextStatistics;
        use super::weights::contribution;

        let query = Query::parse("common rare").unwrap();
        let corpus = Corpus {
            documents: 73, tokens: 1095,
            frequencies: BTreeMap::from([("common".into(), 69), ("rare".into(), 7)]),
        };
        let text = TextStatistics { documents: 73, length: 1095, frequencies: vec![69, 7] };
        let scorer = Scorer::new(query, Statistics::Corpus(&corpus));
        for (frequencies, length) in [([1, 0], 1), ([0, 5], 30), ([7, 2], 42), ([8, 24], 536)] {
            let from_postings: f64 = frequencies.iter().copied().enumerate().map(|(term, tf)| {
                contribution(text.idf(term).unwrap(), Some(text.average()), tf, length)
            }).sum();
            assert_eq!(scorer.score(&frequencies, length).to_bits(), from_postings.to_bits());
        }
    }

    #[cfg(feature = "arrow")]
    #[test]
    fn streaming_and_arrow_scores_are_the_same_binary64() {
        let query = Query::parse(r#"paid "a a b" "a b" ος"#).unwrap();
        let corpus = Corpus {
            documents: 11,
            tokens: 231,
            frequencies: query.terms().iter().cloned().zip([1, 3, 7, 11]).collect(),
        };
        let scorer = Scorer::new(query, Statistics::Corpus(&corpus));
        let cases = [
            String::new(), "paid a a a b ΟΣ".into(), "paid a b a ΟΣ".into(),
            format!("paid a a b ΟΣ {}", "é".repeat(MAX_TOKEN_BYTES)),
            "x ".repeat(1024), "x ".repeat(1025), "x ".repeat(4096),
        ];
        for text in cases {
            let arrow = Analyzer::Simple.analyze(&text);
            assert_eq!(scorer.bm25_text(&text).to_bits(), scorer.bm25_arrow(&arrow).to_bits());
        }
    }

    #[test]
    fn pattern_scoring_counts_each_positive_concrete_term_once() {
        let score = |query, document| Scorer::new(Query::parse(query).unwrap(), Statistics::Unit).bm25_text(document);
        let document = "fox fox foxes dog";
        assert_eq!(
            score("fox* OR fox OR NOT dog", document).to_bits(),
            score("fox foxes", document).to_bits(),
        );
        assert_eq!(score("NOT dog", document), 0.0);
    }

    #[test]
    fn a_ranking_scorer_bounds_with_its_own_weights() {
        let corpus = Corpus { documents: 1, tokens: 1_340_810_819, frequencies: BTreeMap::new() };
        let scoring = Arc::new(Scorer::new(Query::parse("term").unwrap(), Statistics::Corpus(&corpus)));
        let ranking = scoring.for_ranking().unwrap();
        assert_eq!(ranking.term_bound(0, 7, 5), scoring.weights.term_bound(0, 7, 5));
        let outside = Corpus { documents: 0, tokens: 0, frequencies: BTreeMap::from([("term".into(), 1)]) };
        assert!(Arc::new(Scorer::new(Query::parse("term").unwrap(), Statistics::Corpus(&outside))).for_ranking().is_none());
    }
}

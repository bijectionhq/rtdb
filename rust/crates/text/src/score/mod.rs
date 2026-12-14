//! BM25 scoring over admitted corpus statistics and analyzed document terms.

use std::{collections::BTreeMap, sync::Arc};

use crate::query::Query;
use self::{stability::TextStatistics, weights::Weights};

pub mod epoch;
pub mod stability;
pub mod weights;

pub use weights::stored_length;

/// BM25 parameters fixed once for the read. The query binding adds analysis and expansion of raw text.
pub struct Scorer<Q = BoundQuery> {
    query: Q,
    weights: Weights,
}

pub struct BoundQuery {
    query: Query,
    expanded_idfs: Option<BTreeMap<String, f64>>,
}

impl Scorer<()> {
    /// Weights for concrete posting terms in the caller's scoring order.
    pub fn for_postings(statistics: &TextStatistics, scoring: impl IntoIterator<Item = bool>) -> Self {
        let idfs = statistics.frequencies.iter().zip(scoring).map(|(&frequency, scores)| {
            if scores { statistics.term_idf(frequency) } else { 0.0 }
        }).collect();
        Self { query: (), weights: Weights::new(Some(statistics.average()), idfs) }
    }
}

impl<Q> Scorer<Q> {
    /// The document's score from its stored length and frequencies in scoring order.
    pub fn score(&self, frequencies: &[u32], length: u32) -> f64 { self.weights.score(frequencies, length) }

    /// The contribution of one term at its index in scoring order.
    pub fn term_score(&self, term: usize, frequency: u32, length: u32) -> f64 {
        self.weights.term_score(term, frequency, length)
    }
}

impl Scorer {
    /// The corpus frequencies are in the order of `terms`, which includes any admitted expansions.
    pub fn new(query: Query, terms: impl IntoIterator<Item = String>, statistics: &TextStatistics) -> Self {
        let absent = statistics.term_idf(0);
        let mut idfs: Vec<_> = (0..query.terms().len()).map(|term| {
            if query.scores_term(term) { absent } else { 0.0 }
        }).collect();
        let mut expanded_idfs = query.has_patterns().then(BTreeMap::new);
        for (token, &df) in terms.into_iter().zip(&statistics.frequencies) {
            let idf = statistics.term_idf(df);
            if let Some(term) = query.exact_operand(&token) && query.scores_term(term) {
                idfs[term] = idf;
            }
            if let Some(expanded) = &mut expanded_idfs && query.scores_token(&token) {
                expanded.insert(token, idf);
            }
        }
        Self { query: BoundQuery { query, expanded_idfs }, weights: Weights::new(Some(statistics.average()), idfs) }
    }

    pub fn unit(query: Query) -> Self {
        let idfs = (0..query.terms().len()).map(|term| {
            if query.scores_term(term) { 1.0 } else { 0.0 }
        }).collect();
        Self { query: BoundQuery { query, expanded_idfs: None }, weights: Weights::new(None, idfs) }
    }

    pub fn query(&self) -> &Query { &self.query.query }

    pub fn bm25(&self, document: &[String]) -> f64 {
        self.score_document(|visit| {
            document.iter().for_each(|token| visit(token));
            document.len()
        })
    }

    pub fn bm25_text(&self, text: &str) -> f64 {
        self.score_document(|visit| self.query().analyzer().visit_counted_tokens(text, visit).len())
    }

    fn score_document(&self, visit: impl FnOnce(&mut dyn FnMut(&str)) -> usize) -> f64 {
        if self.query().has_patterns() {
            let mut matched = BTreeMap::<String, u32>::new();
            let length = stored_length(visit(&mut |token| {
                if let Some(tf) = matched.get_mut(token) {
                    *tf = tf.saturating_add(1);
                } else if self.query().scores_token(token) {
                    matched.insert(token.to_owned(), 1);
                }
            }));
            matched.into_iter().map(|(token, tf)| {
                let idf = self.query.expanded_idfs.as_ref().map_or(1.0, |terms| terms.get(&token).copied().unwrap_or_default());
                self.weights.score_with_idf(idf, tf, length)
            }).sum()
        } else {
            let mut frequencies = vec![0u32; self.query().terms().len()];
            let length = stored_length(visit(&mut |token| {
                if let Some(term) = self.query().exact_operand(token) {
                    frequencies[term] = frequencies[term].saturating_add(1);
                }
            }));
            self.score(&frequencies, length)
        }
    }

    pub fn for_ranking(self: &Arc<Self>) -> Option<RankScorer> {
        (self.query().supports_postings_intersection() && self.weights.admits_ranking())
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

#[cfg(test)]
mod tests {
    use crate::Analyzer;

    use super::*;

    fn scorer(query: &str, documents: i128, length: i128, counts: &[(&str, i128)]) -> Scorer {
        let frequencies = counts.iter().map(|(_, df)| *df).collect();
        let terms = counts.iter().map(|(term, _)| (*term).to_owned());
        Scorer::new(Query::parse(query).unwrap(), terms, &TextStatistics { documents, length, frequencies })
    }

    #[test]
    fn bm25_favours_rarer_terms_and_shorter_documents() {
        let counts = [("common", 90), ("rare", 2)];
        let scoring = scorer("common rare", 100, 1000, &counts);
        assert!(scoring.bm25_text("rare words here") > scoring.bm25_text("common words here"));
        assert_eq!(scoring.bm25_text("nothing"), 0.0);
        let scoring = scorer("rare", 100, 1000, &counts);
        assert!(scoring.bm25_text("rare") > scoring.bm25_text("rare a b c d e f g h i j k l m n o p q r s t"));
        assert!(Scorer::unit(Query::parse("rare").unwrap()).bm25_text("rare") > 0.0);
    }

    #[test]
    fn posting_and_analyzed_scores_preserve_the_same_bm25_bits() {
        use super::weights::{contribution, idf};

        let sql = scorer("rare common NOT dog", 73, 1095, &[("common", 69), ("rare", 7)]);
        let postings = Scorer::for_postings(&TextStatistics {
            documents: 73, length: 1095, frequencies: vec![7, 69, 3],
        }, [true, true, false]);
        for (frequencies, length) in [([1, 0, 0], 1), ([0, 5, 1], 30), ([7, 2, 0], 42), ([8, 24, 2], 536)] {
            let expected = contribution(idf(73, 7), Some(15.0), frequencies[0], length)
                + contribution(idf(73, 69), Some(15.0), frequencies[1], length);
            assert_eq!(postings.score(&frequencies, length).to_bits(), expected.to_bits());
            assert_eq!(sql.score(&frequencies, length).to_bits(), expected.to_bits());
        }
        let text = "common common rare dog";
        let tokens = Analyzer::Simple.tokens(text);
        assert_eq!(sql.bm25_text(text).to_bits(), postings.score(&[1, 2, 1], 4).to_bits());
        assert_eq!(sql.bm25(&tokens).to_bits(), sql.bm25_text(text).to_bits());
    }

    #[test]
    fn an_empty_corpus_admits_zero_weight_even_with_a_published_frequency() {
        let scoring = Arc::new(scorer("term", 0, 0, &[("term", 1)]));
        assert!(scoring.for_ranking().is_some());
        assert_eq!(scoring.score(&[1], 1), 0.0);
    }

    #[test]
    fn pattern_scoring_counts_each_positive_concrete_term_once() {
        let score = |query, document| Scorer::unit(Query::parse(query).unwrap()).bm25_text(document);
        let document = "fox fox foxes dog";
        assert_eq!(
            score("fox* OR fox OR NOT dog", document).to_bits(),
            score("fox foxes", document).to_bits(),
        );
        assert_eq!(score("NOT dog", document), 0.0);

        let counts = [("fox", 30), ("foxes", 1)];
        assert_eq!(
            scorer("fox* OR fox OR NOT dog", 100, 1000, &counts).bm25_text(document).to_bits(),
            scorer("fox foxes", 100, 1000, &counts).bm25_text(document).to_bits(),
        );
    }

    #[test]
    fn a_ranking_scorer_bounds_with_its_own_weights() {
        let scoring = Arc::new(scorer("term", 1, 1_340_810_819, &[]));
        let ranking = scoring.for_ranking().unwrap();
        assert_eq!(ranking.term_bound(0, 7, 5), scoring.weights.term_bound(0, 7, 5));
    }
}

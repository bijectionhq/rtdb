//! BM25 scoring over admitted corpus statistics and analyzed document terms.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[allow(clippy::indexing_slicing, reason = "The exact operand is an index into the query terms.")]
mod score_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[allow(clippy::indexing_slicing, reason = "The exact operand is an index into the query terms.")]
mod operand_step;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod tally_step;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod document_step;

use std::collections::BTreeMap;

use crate::query::Query;
use self::{stability::TextStatistics, weights::Weights};

#[allow(clippy::indexing_slicing, reason = "The frequency scan checks the slice bound before each read.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod counts;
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
    absent_idf: f64,
}

impl Scorer<()> {
    /// Weights for concrete posting terms in the caller's scoring order.
    pub fn for_postings(statistics: &TextStatistics, scoring: impl IntoIterator<Item = bool>) -> Self {
        let idfs = statistics.frequencies.iter().zip(scoring).map(|(&frequency, scores)| {
            match score_step::posting_frequency(scores, frequency) {
                Some(df) => statistics.term_idf(df),
                None => 0.0,
            }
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
        let mut weights: Vec<_> = (0..query.terms().len()).map(|term| {
            score_step::initial_weight(query.scores_term(term), absent.to_bits())
        }).collect();
        let mut expanded_idfs = score_step::expansion_table(query.has_patterns(), BTreeMap::new());
        for (token, &df) in terms.into_iter().zip(&statistics.frequencies) {
            let idf = statistics.term_idf(df);
            let operand = query.exact_operand(&token).map(|term| (term, query.scores_term(term)));
            operand_step::weigh_operand(&mut weights, score_step::scored_operand(operand), idf.to_bits());
            if let Some(expanded) = &mut expanded_idfs && query.scores_token(&token) {
                expanded.insert(token, idf);
            }
        }
        Self {
            query: BoundQuery { query, expanded_idfs, absent_idf: absent },
            weights: Weights::new(Some(statistics.average()), weights.into_iter().map(f64::from_bits).collect()),
        }
    }

    pub fn query(&self) -> &Query { &self.query.query }

    pub fn bm25_text(&self, text: &str) -> f64 {
        self.score_document(|visit| self.query().analyzer().visit_counted_tokens(text, visit).len())
    }

    fn score_document(&self, visit: impl FnOnce(&mut dyn FnMut(&str)) -> usize) -> f64 {
        use document_step::Plan;
        match document_step::plan(self.query.expanded_idfs.as_ref(), self.query().terms().len()) {
            Plan::Patterns(terms) => self.score_patterns(terms, visit),
            Plan::Single => self.score_single(visit),
            Plan::Inline(width) => self.score_inline(width, visit),
            Plan::Vector => self.score_exact(visit),
        }
    }

    fn score_single(&self, visit: impl FnOnce(&mut dyn FnMut(&str)) -> usize) -> f64 {
        let query = self.query();
        let mut count = 0;
        let length = stored_length(visit(&mut |token| {
            count = document_step::single_count(count, query.exact_operand(token));
        }));
        self.score(&document_step::single_frequencies(count), length)
    }

    /// Small exact queries need only a stack buffer. Scoring sees precisely the query's slots.
    fn score_inline(&self, width: usize, visit: impl FnOnce(&mut dyn FnMut(&str)) -> usize) -> f64 {
        let query = self.query();
        let mut counts = tally_step::empty();
        let length = stored_length(visit(&mut |token| {
            tally_step::tally(&mut counts, width, query.exact_operand(token));
        }));
        self.score(document_step::active_counts(&counts, width), length)
    }

    fn score_patterns(&self, terms: &BTreeMap<String, f64>, visit: impl FnOnce(&mut dyn FnMut(&str)) -> usize) -> f64 {
        let mut matched = BTreeMap::<String, u32>::new();
        let length = stored_length(visit(&mut |token| {
            if let Some(tf) = matched.get_mut(token) {
                *tf = score_step::increment(*tf);
            } else if let Some(first) = score_step::first_match(self.query().scores_token(token)) {
                matched.insert(token.to_owned(), first);
            }
        }));
        matched.into_iter().map(|(token, tf)| {
            let found = terms.get(&token).copied().map(f64::to_bits);
            let bits = score_step::expanded_weight(found, self.query.absent_idf.to_bits());
            self.weights.score_with_idf(f64::from_bits(bits), tf, length)
        }).sum()
    }

    fn score_exact(&self, visit: impl FnOnce(&mut dyn FnMut(&str)) -> usize) -> f64 {
        let mut frequencies = score_step::empty_counts(self.query().terms().len());
        let length = stored_length(visit(&mut |token| {
            score_step::exact_count(&mut frequencies, self.query().exact_operand(token));
        }));
        self.score(&frequencies, length)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_and_pattern_counts_share_the_saturation_boundary() {
        let mut frequencies = vec![3, u32::MAX - 1, 7];
        score_step::exact_count(&mut frequencies, None);
        assert_eq!(frequencies, [3, u32::MAX - 1, 7]);
        for _ in 0..2 {
            score_step::exact_count(&mut frequencies, Some(1));
            assert_eq!(frequencies, [3, u32::MAX, 7]);
        }
        assert_eq!(document_step::single_count(u32::MAX, Some(0)), u32::MAX);
        assert_eq!(document_step::single_count(3, None), 3);
        assert_eq!(document_step::single_count(3, Some(0)), 4);
        assert_eq!(score_step::increment(u32::MAX), u32::MAX);
        assert_eq!(score_step::first_match(false), None);
    }

    #[test]
    fn inline_and_vector_scores_agree_at_the_slot_boundary() {
        for query in ["!!", "a", "a b c d e f g h", "a b c d e f g h i"] {
            let scored = scorer(query, 10, 70, &[("a", 3), ("h", 1)]);
            let text = "h absent a h i";
            let expected = scored.score_exact(|count| scored.query().analyzer().visit_counted_tokens(text, count).len());
            assert_eq!(scored.bm25_text(text).to_bits(), expected.to_bits());
        }
    }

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
        assert_eq!(sql.bm25_text(text).to_bits(), postings.score(&[1, 2, 1], 4).to_bits());
        assert_eq!(scorer("!!", 73, 1095, &[]).bm25_text(text).to_bits(), 0.0_f64.to_bits());
        assert_eq!(postings.score(&[], 4).to_bits(), 0.0_f64.to_bits());
    }

    #[test]
    fn an_empty_corpus_admits_zero_weight_even_with_a_published_frequency() {
        let scoring = scorer("term", 0, 0, &[("term", 1)]);
        assert_eq!(scoring.score(&[1], 1), 0.0);
    }

    #[test]
    fn pattern_scoring_counts_each_positive_concrete_term_once() {
        let document = "fox fox foxes dog";
        let counts = [("fox", 30), ("foxes", 1)];
        assert_eq!(
            scorer("fox* OR fox OR NOT dog", 100, 1000, &counts).bm25_text(document).to_bits(),
            scorer("fox foxes", 100, 1000, &counts).bm25_text(document).to_bits(),
        );
        assert_eq!(scorer("NOT dog", 100, 1000, &counts).bm25_text(document).to_bits(), 0.0_f64.to_bits());
        assert_eq!(
            scorer("fox* OR cat", 100, 1000, &[("fox", 30)]).bm25_text("cat").to_bits(),
            scorer("cat", 100, 1000, &[]).bm25_text("cat").to_bits(),
        );
    }
}

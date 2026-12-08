//! BM25 scoring of documents for an analyzed query, under unit or caller-supplied statistics (Pass K §3 Q5).
//! The weights and the window bound are in [`crate::bm25`]; the analyzers stay in `rtdb-text`.

use std::sync::Arc;

use arrow_array::{Array, StringArray};
use rtdb_text::Query;
use rtdb_value::{
    error::{Anomaly, Result},
    numeric::integer,
    value::Value,
};

use crate::bm25::{Corpus, Statistics, Weights, stored_length};

/// BM25 parameters fixed once for the scan and the SQL expressions that score its rows.
pub struct Scorer {
    query: Query,
    weights: Weights,
}

impl Scorer {
    pub fn new(query: Query, statistics: Statistics<'_>) -> Self {
        let weights = Weights::new(query.terms(), statistics);
        Self { query, weights }
    }

    /// Uses document frequencies in the query's own term order.
    pub fn from_frequencies(query: Query, documents: u64, tokens: u64, frequencies: &[u64]) -> Self {
        let weights = Weights::from_frequencies(query.terms().len(), documents, tokens, frequencies);
        Self { query, weights }
    }

    pub fn query(&self) -> &Query { &self.query }

    pub fn uses_length_normalization(&self) -> bool { self.weights.uses_length_normalization() }

    pub fn uses_unit_term_scores(&self) -> bool { self.weights.uses_unit_term_scores() }

    /// The document's score from its stored length and frequencies in query-term order.
    pub fn score(&self, frequencies: &[u32], length: u32) -> f64 { self.weights.score(frequencies, length) }

    /// The contribution of one term at its index in query-term order.
    pub fn term_score(&self, term: usize, frequency: u32, length: u32) -> f64 {
        self.weights.term_score(term, frequency, length)
    }

    pub fn bm25(&self, document: &[String]) -> f64 {
        let frequencies: Vec<u32> = self.query.terms().iter().map(|term| document.iter().filter(|token| *token == term).count() as u32).collect();
        self.score(&frequencies, stored_length(document.len()))
    }

    /// Scores an analyzer's Arrow token vector with the same term order and length normalization as the index.
    pub fn bm25_arrow(&self, document: &StringArray) -> f64 {
        let frequencies: Vec<u32> = self.query.terms().iter().map(|term| {
            document.iter().filter(|&token| token == Some(term.as_str())).count() as u32
        }).collect();
        self.score(&frequencies, stored_length(document.len()))
    }

    pub fn bm25_text(&self, text: &str) -> f64 {
        let (count, frequencies, _) = self.query.text_terms(text, false);
        self.score(&frequencies, stored_length(count.len()))
    }

    pub fn for_ranking(self: &Arc<Self>) -> Option<RankScorer> {
        self.weights.admits_ranking().then(|| RankScorer(Arc::clone(self)))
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

/// Builds an explicit-corpus BM25 [`Scorer`] from validated statistics values.
pub fn search_corpus_scorer(
    query: Query,
    documents: &Value,
    tokens: &Value,
    frequencies: &Value,
) -> Result<Scorer> {
    let invalid = || {
        Anomaly::incorrect(
            "rtdb.lang/invalid-search-corpus",
            "Search statistics require nonnegative counts and one document frequency per search term",
        )
    };
    let count = |value: &Value| {
        integer(value)
            .and_then(|value| u64::try_from(value).ok())
            .ok_or_else(invalid)
    };
    let Value::List(list) = frequencies else {
        return Err(invalid());
    };
    let documents = count(documents)?;
    let tokens = count(tokens)?;
    if list.len() != query.terms().len() {
        return Err(invalid());
    }
    let frequencies = query
        .terms()
        .iter()
        .zip(list.iter())
        .map(|(term, value)| {
            let frequency = count(value.as_ref())?;
            if frequency > documents || frequency > tokens {
                return Err(invalid());
            }
            Ok((term.clone(), frequency))
        })
        .collect::<Result<_>>()?;
    let corpus = Corpus {
        documents,
        tokens,
        frequencies,
    };
    Ok(Scorer::new(query, Statistics::Supplied(&corpus)))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use rtdb_text::{Analyzer, MAX_TOKEN_BYTES};

    use super::*;

    fn tokens(text: &str) -> Vec<String> { Analyzer::Simple.tokens(text) }

    #[test]
    fn bm25_favours_rarer_terms_and_shorter_documents() {
        let corpus = Corpus { documents: 100, tokens: 1000, frequencies: BTreeMap::from([("common".into(), 90), ("rare".into(), 2)]) };
        let query = Query::parse("common rare");
        let rare = bm25(&query, &tokens("rare words here"), Statistics::Supplied(&corpus));
        let common = bm25(&query, &tokens("common words here"), Statistics::Supplied(&corpus));
        assert!(rare > common, "{rare} > {common}");
        let short = bm25(&Query::parse("rare"), &tokens("rare"), Statistics::Supplied(&corpus));
        let long = bm25(&Query::parse("rare"), &tokens("rare a b c d e f g h i j k l m n o p q r s t"), Statistics::Supplied(&corpus));
        assert!(short > long);
        assert_eq!(bm25(&query, &tokens("nothing"), Statistics::Supplied(&corpus)), 0.0);
        assert!(bm25(&query, &tokens("rare"), Statistics::Unit) > 0.0);
    }

    #[test]
    fn streaming_and_arrow_scores_are_the_same_binary64() {
        let query = Query::parse(r#"paid "a a b" "a b" ος"#);
        let scorer = Scorer::from_frequencies(query, 11, 231, &[1, 3, 7, 11]);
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
    fn a_ranking_scorer_bounds_with_its_own_weights() {
        let corpus = Corpus { documents: 1, tokens: 1_340_810_819, frequencies: BTreeMap::new() };
        let scoring = Arc::new(Scorer::new(Query::parse("term"), Statistics::Supplied(&corpus)));
        let ranking = scoring.for_ranking().unwrap();
        assert_eq!(ranking.term_bound(0, 7, 5), scoring.weights.term_bound(0, 7, 5));
        let outside = Corpus { documents: 0, tokens: 0, frequencies: BTreeMap::from([("term".into(), 1)]) };
        assert!(Arc::new(Scorer::new(Query::parse("term"), Statistics::Supplied(&outside))).for_ranking().is_none());
    }
}

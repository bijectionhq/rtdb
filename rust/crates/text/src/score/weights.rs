//! BM25 term weights, stored document lengths and the window bound, over the query's terms in query-term order.
//! The file uses only `std`, so `verification/run.py` compiles it alone with `rustc --test` to replay the window-bound witness.
//! See verification/smt/rank-bound.smt2 and spec/search.allium.

use std::collections::BTreeMap;

/// Corpus statistics for BM25 scoring.
///
/// Indexed reads use statistics from their admitted corpus.
#[derive(Clone, Copy, Debug)]
pub enum Statistics<'a> {
    Unit,
    Corpus(&'a Corpus),
}

/// Statistics of the documents a score is relative to.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Corpus { pub documents: u64, pub tokens: u64, pub frequencies: BTreeMap<String, u64> }

const K1: f64 = 1.2;
const B: f64 = 0.75;

/// The document length used for BM25 normalization, rounded down on the analyzer's 256-value grid.
pub fn stored_length(tokens: usize) -> u32 {
    let tokens = u32::try_from(tokens).unwrap_or(u32::MAX);
    LENGTHS[LENGTHS.binary_search(&tokens).unwrap_or_else(|index| index - 1)]
}

const LENGTHS: [u32; 256] = [
    0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15,
    16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31,
    32, 33, 34, 35, 36, 37, 38, 39, 40, 42, 44, 46, 48, 50, 52, 54,
    56, 60, 64, 68, 72, 76, 80, 84, 88, 96, 104, 112, 120, 128, 136, 144,
    152, 168, 184, 200, 216, 232, 248, 264, 280, 312, 344, 376, 408, 440, 472, 504,
    536, 600, 664, 728, 792, 856, 920, 984, 1_048, 1_176, 1_304, 1_432, 1_560, 1_688, 1_816, 1_944,
    2_072, 2_328, 2_584, 2_840, 3_096, 3_352, 3_608, 3_864, 4_120, 4_632, 5_144, 5_656, 6_168, 6_680, 7_192, 7_704,
    8_216, 9_240, 10_264, 11_288, 12_312, 13_336, 14_360, 15_384, 16_408, 18_456, 20_504, 22_552, 24_600, 26_648, 28_696, 30_744,
    32_792, 36_888, 40_984, 45_080, 49_176, 53_272, 57_368, 61_464, 65_560, 73_752, 81_944, 90_136, 98_328, 106_520, 114_712, 122_904,
    131_096, 147_480, 163_864, 180_248, 196_632, 213_016, 229_400, 245_784, 262_168, 294_936, 327_704, 360_472, 393_240, 426_008, 458_776, 491_544,
    524_312, 589_848, 655_384, 720_920, 786_456, 851_992, 917_528, 983_064, 1_048_600, 1_179_672, 1_310_744, 1_441_816, 1_572_888, 1_703_960, 1_835_032, 1_966_104,
    2_097_176, 2_359_320, 2_621_464, 2_883_608, 3_145_752, 3_407_896, 3_670_040, 3_932_184, 4_194_328, 4_718_616, 5_242_904, 5_767_192, 6_291_480, 6_815_768, 7_340_056, 7_864_344,
    8_388_632, 9_437_208, 10_485_784, 11_534_360, 12_582_936, 13_631_512, 14_680_088, 15_728_664, 16_777_240, 18_874_392, 20_971_544, 23_068_696, 25_165_848, 27_263_000, 29_360_152, 31_457_304,
    33_554_456, 37_748_760, 41_943_064, 46_137_368, 50_331_672, 54_525_976, 58_720_280, 62_914_584, 67_108_888, 75_497_496, 83_886_104, 92_274_712, 100_663_320, 109_051_928, 117_440_536, 125_829_144,
    134_217_752, 150_994_968, 167_772_184, 184_549_400, 201_326_616, 218_103_832, 234_881_048, 251_658_264, 268_435_480, 301_989_912, 335_544_344, 369_098_776, 402_653_208, 436_207_640, 469_762_072, 503_316_504,
    536_870_936, 603_979_800, 671_088_664, 738_197_528, 805_306_392, 872_415_256, 939_524_120, 1_006_632_984, 1_073_741_848, 1_207_959_576, 1_342_177_304, 1_476_395_032, 1_610_612_760, 1_744_830_488, 1_879_048_216, 2_013_265_944,
];

/// BM25's inverse document frequency for one corpus term.
pub fn idf(documents: i128, frequency: i128) -> f64 {
    // Independent axes can make the published N smaller than this term's df.
    let documents = documents.max(frequency);
    (1.0 + ((documents - frequency) as f64 + 0.5) / (frequency as f64 + 0.5)).ln()
}

/// One term's contribution, with unit normalization when no corpus average is supplied.
pub fn contribution(idf: f64, average: Option<f64>, frequency: u32, length: u32) -> f64 {
    let (frequency, length) = (f64::from(frequency), f64::from(length));
    let norm = average.filter(|average| *average > 0.0).map_or(1.0, |average| 1.0 - B + B * length / average);
    idf * frequency * (K1 + 1.0) / (frequency + K1 * norm)
}

/// BM25 weights fixed once for a query's terms: the average document length and one idf per term in query-term order.
#[derive(Clone, Debug)]
pub struct Weights {
    average: Option<f64>,
    idfs: Vec<f64>,
}

impl Weights {
    pub fn new(terms: &[String], statistics: Statistics<'_>) -> Self {
        let corpus = match statistics {
            Statistics::Unit => None,
            Statistics::Corpus(corpus) => Some(corpus),
        };
        let average = corpus.filter(|corpus| corpus.documents > 0 && corpus.tokens > 0)
            .map(|corpus| corpus.tokens as f64 / corpus.documents as f64);
        let idfs = terms.iter().map(|term| {
            corpus.map_or(1.0, |corpus| {
                if corpus.documents == 0 { return 0.0; }
                let frequency = corpus.frequencies.get(term).copied().unwrap_or_default();
                idf(i128::from(corpus.documents), i128::from(frequency))
            })
        }).collect();
        Self { average, idfs }
    }

    pub fn exclude(&mut self, term: usize) {
        self.idfs[term] = 0.0;
    }

    pub fn score_with_idf(&self, idf: f64, frequency: u32, length: u32) -> f64 {
        contribution(idf, self.average, frequency, length)
    }

    pub fn uses_length_normalization(&self) -> bool { self.average.is_some() }

    pub fn uses_unit_term_scores(&self) -> bool {
        self.average.is_none() && self.idfs.iter().all(|&idf| idf == 1.0)
    }

    /// The document's score from its stored length and frequencies in query-term order.
    pub fn score(&self, frequencies: &[u32], length: u32) -> f64 {
        frequencies.iter().take(self.idfs.len()).enumerate().map(|(term, &frequency)| {
            self.term_score(term, frequency, length)
        }).fold(-0.0, |total, term| total + term)
    }

    /// The contribution of one term at its index in query-term order.
    pub fn term_score(&self, term: usize, frequency: u32, length: u32) -> f64 {
        if frequency == 0 || self.idfs[term] == 0.0 { 0.0 } else { contribution(self.idfs[term], self.average, frequency, length) }
    }

    /// Whether every weight is in the domain of the window bound.
    pub fn admits_ranking(&self) -> bool {
        self.idfs.iter().all(|&idf| idf == 0.0 || (f64::EPSILON / 4096.0..=64.0).contains(&idf))
    }

    /// Bounds a term independently so adding the bounds in score order preserves the bound at each rounding step.
    /// For positive weights in the admitted range, the four operations after normalization are normal binary64.
    /// The selected padding covers rounding of both the row's score and the window's score.
    /// Sound only when [`Weights::admits_ranking`] holds; the scorer reaches it only through its ranking scorer.
    pub fn term_bound(&self, term: usize, maximum_frequency: u32, minimum_length: u32) -> f64 {
        let idf = self.idfs[term];
        if idf == 0.0 || maximum_frequency == 0 { return 0.0; }
        contribution(idf, self.average, maximum_frequency, minimum_length) * (1.0 + 16.0 * f64::EPSILON)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn independent_statistics_axes_keep_idf_positive_when_df_exceeds_n() {
        assert_eq!(idf(128, 129), idf(129, 129));
        assert!(idf(128, 129) > 0.0);
    }

    fn terms(names: &[&str]) -> Vec<String> { names.iter().map(|name| (*name).to_owned()).collect() }

    #[test]
    fn stored_lengths_are_exact_up_to_forty_and_round_down_beyond() {
        assert_eq!((stored_length(0), stored_length(1), stored_length(40)), (0, 1, 40));
        assert!(stored_length(1000) <= 1000 && stored_length(1000) > 900);
        assert_eq!(stored_length(stored_length(1000) as usize), stored_length(1000));
    }

    #[test]
    fn a_rounded_frequency_reversal_still_has_a_conservative_window_bound() {
        let scoring = Weights { average: Some(1_340_810_819.0), idfs: vec![1.0] };
        assert!(scoring.admits_ranking());
        let (frequency, length) = (402_652_755, 402_653_208);
        let score = scoring.score(&[frequency], length);
        let unpadded = scoring.score(&[frequency + 1], length);
        assert_eq!(score.to_bits(), 0x4001_9999_992e_8a4d);
        assert_eq!(unpadded.to_bits(), 0x4001_9999_992e_8a4c);
        assert!(score <= scoring.term_bound(0, frequency + 1, length), "rounded score exceeds its window bound");
    }

    #[test]
    fn a_weight_outside_the_proof_domain_cannot_admit_ranked_pruning() {
        let scoring = Weights { average: None, idfs: vec![-1.0] };
        assert!(!scoring.admits_ranking());
        assert!(scoring.score(&[1], 1) < 0.0);
    }

    #[test]
    fn an_empty_corpus_admits_zero_weight_even_with_a_published_frequency() {
        let corpus = Corpus { documents: 0, tokens: 0, frequencies: BTreeMap::from([("term".into(), 1)]) };
        let scoring = Weights::new(&terms(&["term"]), Statistics::Corpus(&corpus));
        assert!(scoring.admits_ranking());
        assert_eq!(scoring.score(&[1], 1), 0.0);
    }
}

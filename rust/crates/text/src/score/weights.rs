//! BM25 term weights and stored document lengths in query-term order.

const K1: f64 = 1.2;
const B: f64 = 0.75;

/// The document length used for BM25 normalization, rounded down on the analyzer's 256-value grid.
pub fn stored_length(tokens: usize) -> u32 {
    super::counts::floor_length(&LENGTHS, tokens)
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
/// Its logarithm is the pinned crate's, because the platform's can differ in the last bit, and nodes compare scores exactly.
/// The rank certificate also relies on its error bound.
pub fn idf(documents: i128, frequency: i128) -> f64 {
    // Independent axes can make the published N smaller than this term's df.
    let documents = super::counts::idf_documents(documents, frequency);
    libm::log(1.0 + ((documents - frequency) as f64 + 0.5) / (frequency as f64 + 0.5))
}

/// One term's contribution, with unit normalization when no corpus average is supplied.
pub fn contribution(idf: f64, average: Option<f64>, frequency: u32, length: u32) -> f64 {
    let (frequency, length) = (f64::from(frequency), f64::from(length));
    let norm = super::counts::normalizer(average.map(f64::to_bits))
        .map_or(1.0, |bits| 1.0 - B + B * length / f64::from_bits(bits));
    idf * frequency * (K1 + 1.0) / (frequency + K1 * norm)
}

/// BM25 weights fixed once for a query's terms: the average document length and one idf per term in query-term order.
#[derive(Clone, Debug)]
pub struct Weights {
    average: Option<f64>,
    idfs: Vec<f64>,
}

impl Weights {
    pub(super) fn new(average: Option<f64>, idfs: Vec<f64>) -> Self {
        Self { average, idfs }
    }

    pub fn score_with_idf(&self, idf: f64, frequency: u32, length: u32) -> f64 {
        contribution(idf, self.average, frequency, length)
    }

    /// The document's score from its stored length and frequencies in query-term order.
    pub fn score(&self, frequencies: &[u32], length: u32) -> f64 {
        super::counts::score_terms(frequencies, self.idfs.len(), length, 0.0, |total, term, frequency, length| {
            total + self.term_score(term, frequency, length)
        })
    }

    /// The contribution of one term at its index in query-term order.
    #[allow(clippy::indexing_slicing, reason = "Callers pass the index of a term in the scoring order that these weights were built for.")]
    pub fn term_score(&self, term: usize, frequency: u32, length: u32) -> f64 {
        let Some(index) = super::counts::term_index(term, frequency) else { return 0.0; };
        match super::counts::nonzero_weight(self.idfs[index].to_bits()) {
            None => 0.0,
            Some(bits) => contribution(f64::from_bits(bits), self.average, frequency, length),
        }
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

    #[test]
    fn idf_has_the_same_bits_on_every_platform() {
        for (documents, frequency, bits) in [
            (1, 1, 0x3fd2_6962_1134_db92_u64), (3, 1, 0x3fef_62f4_0794_a7ba), (3, 2, 0x3fde_148a_1a27_26ce),
            (6, 5, 0x3fce_de65_f588_45bc), (73, 7, 0x4002_5034_346a_9c96), (1000, 1, 0x401a_035e_5e18_fee0),
        ] {
            assert_eq!(idf(documents, frequency).to_bits(), bits, "idf({documents}, {frequency})");
        }
    }

    #[test]
    fn normalization_preserves_every_strictly_positive_average() {
        use super::super::counts::normalizer;
        assert_eq!(normalizer(None), None);
        for value in [0.0, -0.0, -1.0, f64::NEG_INFINITY, f64::NAN, -f64::NAN,
            f64::from_bits(1), 1.0, f64::MAX, f64::INFINITY] {
            assert_eq!(normalizer(Some(value.to_bits())), (value > 0.0).then_some(value.to_bits()));
            let expected = if value > 0.0 { 1.0 - B + B * 17.0 / value } else { 1.0 };
            let weighted = 3.0 * 2.0 * (K1 + 1.0) / (2.0 + K1 * expected);
            assert_eq!(contribution(3.0, Some(value), 2, 17).to_bits(), weighted.to_bits());
        }
    }

    #[test]
    fn an_absent_term_skips_lookup_and_both_signs_of_zero_skip_scoring() {
        let weights = Weights::new(None, vec![0.0, -0.0, 0.5]);
        assert_eq!(weights.term_score(usize::MAX, 0, 1).to_bits(), 0);
        assert_eq!(weights.term_score(0, 1, 1).to_bits(), 0);
        assert_eq!(weights.term_score(1, 1, 1).to_bits(), 0);
        assert_eq!(weights.term_score(2, 1, 1), contribution(0.5, None, 1, 1));
        assert_eq!(super::super::counts::nonzero_weight(1), Some(1));
        assert_eq!(super::super::counts::nonzero_weight(u64::MAX), Some(u64::MAX));
    }

    #[test]
    fn every_stored_length_starts_a_bucket_and_the_last_one_never_wraps() {
        assert_eq!(LENGTHS.first(), Some(&0));
        for pair in LENGTHS.windows(2) {
            assert!(pair[0] < pair[1]);
            assert_eq!(stored_length(pair[0] as usize), pair[0]);
            assert_eq!(stored_length(pair[1] as usize - 1), pair[0]);
            assert_eq!(stored_length(pair[1] as usize), pair[1]);
        }
        assert_eq!(stored_length(usize::MAX), 2_013_265_944);
        assert_eq!(super::super::counts::floor_length(&[], 3), 0);
        assert_eq!(super::super::counts::floor_length(&[5, 5, 7], 4), 0);
        assert_eq!(super::super::counts::floor_length(&[5, 5, 7], 6), 5);
    }

    #[test]
    fn stored_lengths_are_exact_up_to_forty_and_round_down_beyond() {
        assert_eq!((stored_length(0), stored_length(1), stored_length(40)), (0, 1, 40));
        assert!(stored_length(1000) <= 1000 && stored_length(1000) > 900);
        assert_eq!(stored_length(stored_length(1000) as usize), stored_length(1000));
    }

    #[test]
    fn each_paired_slot_adds_to_the_previous_rounded_total_in_query_order() {
        let large = (1u64 << 53) as f64;
        let first = Weights::new(None, vec![large, 1.0, 1.0]);
        let last = Weights::new(None, vec![1.0, 1.0, large]);
        assert_eq!(first.score(&[1, 1, 1], 40).to_bits(), large.to_bits());
        assert_eq!(last.score(&[1, 1, 1], 40).to_bits(), (large + 2.0).to_bits());
        assert_eq!(last.score(&[1, 1], 40), 2.0);
        assert_eq!(last.score(&[1, 1, 0, u32::MAX], 40), 2.0);
        assert_eq!(last.score(&[], 40).to_bits(), 0);
        assert_eq!(Weights::new(None, vec![]).score(&[1], 40).to_bits(), 0);
        let distinct = Weights::new(Some(7.0), vec![3.0, 5.0, 11.0]);
        let expected = contribution(3.0, Some(7.0), 2, 19) + contribution(11.0, Some(7.0), 13, 19);
        assert_eq!(distinct.score(&[2, 0, 13], 19).to_bits(), expected.to_bits());
    }

    #[test]
    fn rounded_scores_can_reverse_frequency_order() {
        let scoring = Weights { average: Some(1_340_810_819.0), idfs: vec![1.0] };
        let (frequency, length) = (402_652_755, 402_653_208);
        let score = scoring.score(&[frequency], length);
        let unpadded = scoring.score(&[frequency + 1], length);
        assert_eq!(score.to_bits(), 0x4001_9999_992e_8a4d);
        assert_eq!(unpadded.to_bits(), 0x4001_9999_992e_8a4c);
        assert!(score > unpadded);
    }
}

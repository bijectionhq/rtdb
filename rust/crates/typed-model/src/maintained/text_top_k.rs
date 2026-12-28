pub use rtdb_text::{
    Analyzer as TextAnalyzerKind,
    query::Query as TextQuery,
    score::stability::{TextCandidate, TextStatistics},
};

/// Whether the baseline text read used exact signed-entry statistics or published epoch statistics.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum TextCorpusMode {
    /// Exact signed-entry corpus statistics (`N`, `length`, `df` reflect every committed row).
    Exact,
    /// Published epoch statistics (`AxisHistory` drift bands): any corpus delta could cross
    /// an epoch publication or rare-term threshold and forces [`RefillReason::CorpusStatsDrifted`].
    PublishedEpoch,
}

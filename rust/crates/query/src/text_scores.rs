use std::{collections::BTreeMap, sync::Arc};

use rtdb_budget::memory::MemoryReservation;
use rtdb_plan::ColumnId;
use rtdb_text::{Analyzer, score::Scorer};
use rtdb_value::error::{Anomaly, Result};

/// Statistics used by the cursor's SQL text expressions.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TextStatisticsFootprint {
    pub exact_statistics: bool,
    pub text_statistics_partition_limit: bool,
}

pub(crate) struct TextBindings {
    pub(crate) scorers: BTreeMap<(ColumnId, Analyzer), BTreeMap<String, Arc<Scorer>>>,
    pub footprint: TextStatisticsFootprint,
    pub(crate) _memory: Arc<MemoryReservation>,
}

impl TextBindings {
    pub fn scorer(&self, column: ColumnId, probe: &str, analyzer: Analyzer) -> Option<&Arc<Scorer>> {
        self.scorers.get(&(column, analyzer))?.get(probe)
    }
}

impl rtdb_lang::context::TextScores for TextBindings {
    fn score(&self, column: u32, probe: &str, analyzer: &str, document: &str) -> Result<f64> {
        let scorer = self.scorer(ColumnId(column), probe, Analyzer::require(analyzer)?).ok_or_else(requires_index)?;
        Ok(scorer.bm25_text(document))
    }
}

pub(crate) fn requires_index() -> Anomaly {
    Anomaly::from_code(rtdb_lang::errors::REQUIRES_INDEX,
        "SEARCH_SCORE requires a stored column with an admitted search index, and a literal or bound text probe")
}

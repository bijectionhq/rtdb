#[path = "text_scores_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod text_scores_step;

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
        use text_scores_step::Lookup;
        let probes = match text_scores_step::lookup(self.scorers.len()) {
            Lookup::Empty => return None,
            Lookup::Only => {
                let ((stored, bound), probes) = self.scorers.first_key_value()?;
                text_scores_step::binding(stored.0, column.0, *bound == analyzer, probes)?
            }
            Lookup::Many => self.scorers.get(&(column, analyzer))?,
        };
        match text_scores_step::lookup(probes.len()) {
            Lookup::Empty => None,
            Lookup::Only => {
                let (stored, scorer) = probes.first_key_value()?;
                text_scores_step::probe(stored, probe, scorer)
            }
            Lookup::Many => probes.get(probe),
        }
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

#[cfg(test)]
mod tests {
    use super::text_scores_step::{Lookup, binding, lookup, probe};

    #[test]
    fn a_single_scorer_still_requires_all_three_keys() {
        assert!(matches!(lookup(0), Lookup::Empty));
        assert!(matches!(lookup(1), Lookup::Only));
        assert!(matches!(lookup(2), Lookup::Many));
        assert_eq!(binding(3, 4, true, 7), None);
        assert_eq!(binding(3, 3, false, 7), None);
        assert_eq!(binding(3, 3, true, 7), Some(7));
        assert_eq!(probe("Résumé", "résumé", 7), None);
        assert_eq!(probe("", "", 7), Some(7));
    }
}

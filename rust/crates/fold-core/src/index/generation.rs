//! Index generations (round-27 E4, wave 46 I5) and the purge surfaces of an index (wave 46 I8).
//!
//! A deploy that adds or changes a projection stages a generation at a logged position, so every replica, failover and
//! fork agrees on it. From that position the writer maintains the staged generation's head section in each commit, and a
//! backfill derives a section for every retained segment, history included. The define that names the projection
//! commits with its release only when that coverage is complete, and activates the generation at its own position.
//! A committed schema therefore never names an uncovered index, no read mixes generations, and nothing is `Building`.

use rtdb_value::error::{Anomaly, Result};

use super::projection::Kind;

/// One generation of an index: the projection identity it derives ([`super::projection::Projection::identity`]) and
/// the log position that staged it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Generation {
    pub identity: [u8; 32],
    pub staged_at: u64,
}

/// How far a staged generation's backfill has come: the retained segments it must cover and those it has.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Coverage {
    pub segments: u64,
    pub built: u64,
}

impl Coverage {
    pub fn complete(self) -> bool { self.built >= self.segments }
}

/// The generations of one index: those activated, each from its activation position, and at most one staged.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Generations {
    activated: Vec<(u64, Generation)>,
    staged: Option<(Generation, Coverage)>,
}

impl Generations {
    /// Stages `generation`, replacing an earlier staged one, whose sections are dropped with it.
    pub fn stage(&mut self, generation: Generation, coverage: Coverage) {
        self.staged = Some((generation, coverage));
    }

    /// Records the staged generation's backfill progress.
    pub fn covered(&mut self, coverage: Coverage) -> Result<()> {
        let Some((_, staged)) = self.staged.as_mut() else {
            return Err(Anomaly::from_code(crate::errors::NO_STAGED_INDEX, "No index generation is staged"));
        };
        *staged = coverage;
        Ok(())
    }

    /// Activates the staged generation at `at`, the position of the define that commits it with its release; refused
    /// while its coverage is incomplete, so the define waits rather than naming an uncovered index.
    pub fn activate(&mut self, at: u64) -> Result<Generation> {
        let Some((generation, coverage)) = self.staged else {
            return Err(Anomaly::from_code(crate::errors::NO_STAGED_INDEX, "No index generation is staged"));
        };
        if !coverage.complete() || at < generation.staged_at {
            return Err(Anomaly::from_code(crate::errors::STAGED_INDEX_UNCOVERED, "A staged index generation does not yet cover every retained segment"));
        }
        self.staged = None;
        self.activated.push((at, generation));
        Ok(generation)
    }

    /// The one generation a read at `cut` uses: the last activated at or before it.
    pub fn active_at(&self, cut: u64) -> Option<Generation> {
        self.activated.iter().rev().find(|(at, _)| *at <= cut).map(|(_, generation)| *generation)
    }

    /// The generation staged and not yet active, which reads never use.
    pub fn staged(&self) -> Option<(Generation, Coverage)> { self.staged }
}

/// One physical surface an index keeps, each listed in a `PurgeReceipt` once an erase has rewritten or released it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum IndexSurface {
    /// Segment sections, summaries included, rewritten with the segments holding an erased version or its retraction.
    Sections,
    /// In-memory head sections, which hide erased versions from the erase cut and drop them at the next flush.
    Head,
    /// Vector router generations trained on a sample holding an erased unit, retrained and retired.
    Router,
}

impl IndexSurface {
    /// The surfaces an index of `kind` keeps.
    pub fn of(kind: &Kind) -> &'static [IndexSurface] {
        match kind {
            Kind::Vector { .. } => &[Self::Sections, Self::Head, Self::Router],
            Kind::Ordered { .. } | Kind::Text { .. } | Kind::Spatial { .. } => &[Self::Sections, Self::Head],
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn generation(byte: u8, staged_at: u64) -> Generation { Generation { identity: [byte; 32], staged_at } }

    #[test]
    fn a_staged_generation_activates_only_once_covered_and_reads_never_mix_generations() {
        let mut generations = Generations::default();
        generations.stage(generation(1, 10), Coverage { segments: 2, built: 0 });
        assert!(generations.activate(11).is_err());
        generations.covered(Coverage { segments: 2, built: 2 }).unwrap();
        assert_eq!(generations.activate(12).unwrap(), generation(1, 10));
        generations.stage(generation(2, 20), Coverage { segments: 0, built: 0 });
        generations.activate(25).unwrap();
        assert_eq!(generations.active_at(11), None);
        assert_eq!(generations.active_at(12), Some(generation(1, 10)));
        assert_eq!(generations.active_at(24), Some(generation(1, 10)));
        assert_eq!(generations.active_at(25), Some(generation(2, 20)));
        assert!(generations.activate(30).is_err(), "nothing is staged");
    }

    #[test]
    fn only_a_vector_index_keeps_a_router_surface() {
        assert!(IndexSurface::of(&Kind::Vector { column: "v".to_owned(), dimensions: 4 }).contains(&IndexSurface::Router));
        assert!(!IndexSurface::of(&Kind::Spatial { column: "at".to_owned() }).contains(&IndexSurface::Router));
    }
}

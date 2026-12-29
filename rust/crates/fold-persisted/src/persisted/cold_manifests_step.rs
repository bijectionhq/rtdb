//! What a read of the cold archive counts, and which runs and manifests it takes.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Counters tracking in-memory cold-manifest summary pruning and `BufferPool` manifest loads.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct ColdReadStats {
    pub summaries_considered: u64,
    pub summaries_pruned: u64,
    pub manifests_loaded: u64,
    pub cold_runs_selected: u64,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for ColdReadStats {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.summaries_considered == 0, out.summaries_pruned == 0,
        out.manifests_loaded == 0, out.cold_runs_selected == 0,
    ))]
    fn default() -> Self {
        Self { summaries_considered: 0, summaries_pruned: 0, manifests_loaded: 0, cold_runs_selected: 0 }
    }
}

/// One step of a read that its counters tell.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum ColdStep {
    SummaryKept,
    SummaryPruned,
    ManifestLoaded,
    RunSelected,
}

#[cfg(verus_keep_ghost)]
verus! {

/// `count` and one more. The greatest count stays.
pub open spec fn next(count: u64) -> u64 {
    if count < u64::MAX { (count + 1) as u64 } else { count }
}

/// The counters after one step.
pub(crate) open spec fn told(held: ColdReadStats, step: ColdStep) -> ColdReadStats {
    match step {
        ColdStep::SummaryKept => ColdReadStats { summaries_considered: next(held.summaries_considered), ..held },
        ColdStep::SummaryPruned => ColdReadStats {
            summaries_considered: next(held.summaries_considered), summaries_pruned: next(held.summaries_pruned), ..held
        },
        ColdStep::ManifestLoaded => ColdReadStats { manifests_loaded: next(held.manifests_loaded), ..held },
        ColdStep::RunSelected => ColdReadStats { cold_runs_selected: next(held.cold_runs_selected), ..held },
    }
}

}

/// `count` and one more. The greatest count stays.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == next(count)))]
pub(crate) fn one_more(count: u64) -> u64 {
    if count < u64::MAX { count + 1 } else { count }
}

/// The step that a summary is, by whether a version of it may stand in the window.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is SummaryKept <==> stands, out is SummaryPruned <==> !stands,
))]
pub(crate) fn summary_step(stands: bool) -> ColdStep {
    if stands { ColdStep::SummaryKept } else { ColdStep::SummaryPruned }
}

/// The counters after one step.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == told(held, step)))]
pub(crate) fn tallied(held: ColdReadStats, step: ColdStep) -> ColdReadStats {
    let mut stats = held;
    match step {
        ColdStep::SummaryKept => {
            stats.summaries_considered = one_more(held.summaries_considered);
        }
        ColdStep::SummaryPruned => {
            stats.summaries_considered = one_more(held.summaries_considered);
            stats.summaries_pruned = one_more(held.summaries_pruned);
        }
        ColdStep::ManifestLoaded => {
            stats.manifests_loaded = one_more(held.manifests_loaded);
        }
        ColdStep::RunSelected => {
            stats.cold_runs_selected = one_more(held.cold_runs_selected);
        }
    }
    stats
}

/// Whether a run may hold a version that the read asks for: one stands in the window, and the run reaches the first
/// commit that the read takes as new.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> stands && reaches))]
pub(crate) fn may_hold(stands: bool, reaches: bool) -> bool {
    stands && reaches
}

/// Whether a run may hold the row that is asked for (`holds`). A read that names no row takes every run.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> holds != Some(false)))]
pub(crate) fn admits_row(holds: Option<bool>) -> bool {
    match holds {
        Some(holds) => holds,
        None => true,
    }
}

/// Whether a section read opens a manifest: it reaches the generation of the key, and it records the key's section.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> reaches && records))]
pub(crate) fn opens_section(reaches: bool, records: bool) -> bool {
    reaches && records
}

/// Whether the metadata of a run is sealed: both its object and its length are recorded.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> object && length))]
pub(crate) fn is_sealed(object: bool, length: bool) -> bool {
    object && length
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn pruning_the_first_summary_loads_no_manifest_and_selects_no_run() {
        assert_eq!(tallied(ColdReadStats::default(), summary_step(false)), ColdReadStats {
            summaries_considered: 1, summaries_pruned: 1, manifests_loaded: 0, cold_runs_selected: 0,
        });
    }
}

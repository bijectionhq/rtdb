mod candidates;
mod matches;
mod ordered;
mod ranking;

// The proof harness mounts this source at its current path.
#[path = "../../query/src/rank_cutoff.rs"]
pub mod rank_cutoff;

pub use candidates::{CandidateIids, IidScope, OrderedIidBuffer};
pub use matches::{ConstantEvaluator, FileMatches, MatchAnswers, PreparedSearchQuery};
pub use ordered::{OrderedBatches, OrderedCandidates, OrderedScan};
pub use ranking::{QueryRanking, QueryWinners, RankOutcome, RankSource, RankWork, RankedRow, run_rank_partition};

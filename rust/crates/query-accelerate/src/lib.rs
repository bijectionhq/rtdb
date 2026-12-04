mod candidates;
mod matches;
mod ordered;

pub use candidates::{CandidateIids, IidScope, OrderedIidBuffer};
pub use matches::{ConstantEvaluator, FileMatches, MatchAnswers, PreparedSearchQuery};
pub use ordered::{OrderedBatches, OrderedCandidates, OrderedScan};

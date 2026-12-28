//! Admission of the recall target and model name of a vector index.
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The recall projection of the binary64 domain. Zero is an admissible distance for every recall.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (0 < recall && recall <= 4607182418800017408)))]
pub fn valid_recall(recall: u64) -> bool {
    recall != 0 && recall <= 0x3ff0_0000_0000_0000
}

/// A declared recall must be usable in a query and a declared model must have a name.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == ((recall matches Some(bits) ==> (0 < bits && bits <= 4607182418800017408)) && model_bytes != Some(0usize)),
))]
pub fn vector_options_valid(recall: Option<u64>, model_bytes: Option<usize>) -> bool {
    let valid = match recall {
        Some(bits) => valid_recall(bits),
        None => true,
    };
    valid && !matches!(model_bytes, Some(0))
}

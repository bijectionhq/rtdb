//! What a statement reserves for its scorers, and which statistics of a corpus each of them may use.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The number of bytes, or the largest that a length holds.
pub open spec fn within_length(bytes: int) -> int { if bytes <= usize::MAX { bytes } else { usize::MAX as int } }

/// The memory of a new scorer for a query of so many bytes.
pub open spec fn scorer_size(probe: int) -> int { probe * 32 + 512 }

/// The memory of a map entry under a text of so many bytes.
pub open spec fn entry_size(text: int) -> int { text + 128 }

}

/// The aliases that a column may still go through, or none where it went through as many as there are and came round.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> remaining == 0,
        out matches Some(left) ==> left + 1 == remaining,
))]
pub(super) fn aliases_left(remaining: usize) -> Option<usize> {
    if remaining == 0 { None } else { Some(remaining - 1) }
}

/// Whether a column is another name for the one that a scan reads.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> column != origin))]
pub(super) fn is_alias(column: u32, origin: u32) -> bool {
    column != origin
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == within_length(scorer_size(probe as int))))]
pub(super) fn scorer_bytes(probe: usize) -> usize {
    if probe <= (usize::MAX - 512) / 32 { probe * 32 + 512 } else { usize::MAX }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == within_length(entry_size(text as int))))]
pub(super) fn entry_bytes(text: usize) -> usize {
    if text <= usize::MAX - 128 { text + 128 } else { usize::MAX }
}

/// Whether the published epochs can answer for a partition: it has a recorded time, the read is of that very time and of no
/// earlier valid time, and nothing lies over the snapshot.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (recorded == Some(system_time) && valid_time >= system_time && !overlaid),
))]
pub(super) fn reads_epoch(recorded: Option<i64>, system_time: i64, valid_time: i64, overlaid: bool) -> bool {
    match recorded {
        Some(time) => system_time == time && valid_time >= time && !overlaid,
        None => false,
    }
}

/// Whether a partition reads its sections at once. A hidden corpus reads none, and one at home may do with its epochs.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (!hidden && !home)))]
pub(super) fn reads_sections_first(hidden: bool, home: bool) -> bool {
    !hidden && !home
}

/// Whether each document has to be admitted by its label or its end before it counts.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !(sees_all && !may_expire)))]
pub(super) fn admits_each(sees_all: bool, may_expire: bool) -> bool {
    !sees_all || may_expire
}

/// Whether a term of the index joins the query: a pattern that scores matches it, and it is not there yet.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (scoring == Some(true) && !held)))]
pub(super) fn joins_query(scoring: Option<bool>, held: bool) -> bool {
    match scoring {
        Some(scoring) => scoring && !held,
        None => false,
    }
}

/// Whether no total of a corpus is negative.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (documents >= 0 && length >= 0
        && forall|at: int| 0 <= at < frequencies@.len() ==> #[trigger] frequencies@[at] >= 0),
))]
pub(super) fn are_counts(documents: i128, length: i128, frequencies: &[i128]) -> bool {
    if documents < 0 || length < 0 { return false; }
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            documents >= 0,
            length >= 0,
            at <= frequencies@.len(),
            forall|before: int| 0 <= before < at ==> #[trigger] frequencies@[before] >= 0,
        decreases frequencies@.len() - at,
    ))]
    while at < frequencies.len() {
        if frequencies[at] < 0 {
            #[cfg(verus_keep_ghost)]
            proof! { assert(frequencies@[at as int] < 0); }
            return false;
        }
        at += 1;
    }
    true
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn sizes_stop_at_the_largest_length() {
        for probe in [0, 7, (usize::MAX - 512) / 32, (usize::MAX - 512) / 32 + 1, usize::MAX] {
            assert_eq!(scorer_bytes(probe), probe.saturating_mul(32).saturating_add(512));
            assert_eq!(entry_bytes(probe), probe.saturating_add(128));
        }
    }

    #[test]
    fn epochs_answer_only_at_their_recorded_time() {
        assert!(reads_epoch(Some(4), 4, 4, false) && reads_epoch(Some(4), 4, 9, false));
        assert!(!reads_epoch(Some(4), 3, 4, false) && !reads_epoch(Some(4), 4, 3, false));
        assert!(!reads_epoch(None, 4, 4, false) && !reads_epoch(Some(4), 4, 4, true));
    }

    #[test]
    fn one_negative_total_is_no_count() {
        assert!(are_counts(0, 0, &[]) && are_counts(2, 9, &[0, 2]));
        assert!(!are_counts(-1, 0, &[]) && !are_counts(0, -1, &[]) && !are_counts(2, 9, &[2, -1]));
    }
}

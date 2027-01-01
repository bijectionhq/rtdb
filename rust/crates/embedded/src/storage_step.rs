//! Evidence used across log publication, site inspection and journal assembly.
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (cursor && digest)))]
pub(crate) fn trim_confirmed(cursor: bool, digest: bool) -> bool {
    cursor && digest
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 1 <= tag <= 3,
    ensures out <==> tag == 3, !out <==> tag < 3,
))]
pub(crate) fn ends_fragment(tag: u8) -> bool {
    tag == 3
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (previous || paired)))]
pub(crate) fn has_checkpoint(previous: bool, paired: bool) -> bool {
    previous || paired
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires before <= after,
    ensures out <==> after > before,
))]
pub(crate) fn publish_clock(before: u64, after: u64) -> bool {
    before != after
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (blocked && standalone)))]
pub(crate) fn already_open(blocked: bool, standalone: bool) -> bool {
    blocked && standalone
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_matching_trim_evidence_reopens_the_writer() {
        assert!(trim_confirmed(true, true));
        assert!(!trim_confirmed(false, true));
        assert!(!trim_confirmed(true, false));
        assert!(!already_open(true, false));
        assert!(already_open(true, true));
    }

    #[test]
    fn partial_records_and_unchanged_samples_wait() {
        assert!(!ends_fragment(1));
        assert!(!ends_fragment(2));
        assert!(ends_fragment(3));
        assert!(!publish_clock(3, 3));
        assert!(publish_clock(3, 4));
        assert!(has_checkpoint(true, false));
        assert!(has_checkpoint(false, true));
        assert!(!has_checkpoint(false, false));
    }
}

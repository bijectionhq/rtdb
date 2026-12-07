#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Eq, PartialEq))]
pub enum Readiness {
    Regressed,
    Writable(u64),
    Fresh(u64),
    Replaying { cut: u64, target: u64 },
    AtCut(u64),
}

#[cfg(verus_keep_ghost)]
verus! {
/// `cut` is a reader's version and `head_frontier` is the log head's frontier, `stream.version(head)`, never the
/// head's log position (engine audit A49), so `Regressed`, `Fresh` and `Replaying` compare versions only.
pub open spec fn expected_readiness(
    cut: u64,
    head_frontier: u64,
    linearizable: bool,
    sealed_mine: Option<u64>,
    target: u64,
    writer: bool,
) -> Readiness {
    if linearizable && head_frontier < cut {
        Readiness::Regressed
    } else if writer && sealed_mine == Some(cut) {
        Readiness::Writable(cut)
    } else if linearizable && cut == head_frontier {
        Readiness::Fresh(cut)
    } else if cut < target {
        Readiness::Replaying { cut, target }
    } else {
        Readiness::AtCut(cut)
    }
}

/// The aligned stream map's version of a log position: `stream.version(lsn) = lsn + offset`.
pub open spec fn aligned_version(lsn: u64, offset: u64) -> u64 {
    (lsn + offset) as u64
}

/// The readiness against the log head `head_lsn` under the aligned map: the head enters as its frontier.
pub open spec fn expected_readiness_at_log_head(
    cut: u64,
    head_lsn: u64,
    offset: u64,
    linearizable: bool,
    sealed_mine: Option<u64>,
    target: u64,
    writer: bool,
) -> Readiness {
    expected_readiness(cut, aligned_version(head_lsn, offset), linearizable, sealed_mine, target, writer)
}
}

/// `head` is the log head's frontier, `stream.version(head)`: whoever wires this passes the version, never the Lsn.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == expected_readiness(cut, head, linearizable, sealed_mine, target, writer),
))]
pub fn readiness(
    cut: u64,
    head: u64,
    linearizable: bool,
    sealed_mine: Option<u64>,
    target: u64,
    writer: bool,
) -> Readiness {
    if linearizable && head < cut {
        return Readiness::Regressed;
    }

    if writer && matches!(sealed_mine, Some(sealed) if sealed == cut) {
        return Readiness::Writable(cut);
    }

    if linearizable && cut == head {
        return Readiness::Fresh(cut);
    }

    if cut < target {
        return Readiness::Replaying { cut, target };
    }

    Readiness::AtCut(cut)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::{Readiness, readiness};

    #[test]
    fn readiness_linearizable_regression_overrides_an_own_seal() {
        assert_eq!(
            readiness(8, 7, true, Some(8), 8, true),
            Readiness::Regressed,
        );
        assert_eq!(
            readiness(8, 7, false, Some(8), 8, true),
            Readiness::Writable(8),
        );
    }

    #[test]
    fn readiness_writer_waits_for_the_exact_sealed_cut() {
        assert_eq!(
            readiness(7, 8, true, Some(8), 8, true),
            Readiness::Replaying { cut: 7, target: 8 },
        );
        assert_eq!(
            readiness(8, 8, true, Some(8), 8, true),
            Readiness::Writable(8),
        );
        assert_eq!(readiness(9, 9, true, Some(8), 9, true), Readiness::Fresh(9),);
    }

    #[test]
    fn readiness_follower_requires_a_linearizable_head_to_report_freshness() {
        assert_eq!(readiness(0, 0, true, None, 0, false), Readiness::Fresh(0));
        assert_eq!(readiness(0, 0, false, None, 0, false), Readiness::AtCut(0));
        assert_eq!(
            readiness(8, 8, true, Some(8), 8, false),
            Readiness::Fresh(8),
        );
        assert_eq!(readiness(8, 7, false, None, 8, false), Readiness::AtCut(8),);
    }
}

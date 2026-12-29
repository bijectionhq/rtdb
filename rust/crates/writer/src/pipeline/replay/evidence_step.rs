//! What shows that the applied prefix is current, and what an answer from it may say.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How an answer that was judged without an append goes out.
pub(super) enum Judged {
    /// Its row is not acknowledged on this history.
    Unknown,
    /// From the acknowledged row.
    Recorded,
    /// At the version that it was judged at.
    Waiting,
}

/// Whether the prefix has an epoch above the one that its writer appends under.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (writer is Some && writer->Some_0 < applied),
))]
pub(super) fn is_deposed(applied: u64, writer: Option<u64>) -> bool {
    match writer {
        Some(epoch) => applied > epoch,
        None => false,
    }
}

/// `acknowledged` is absent for an answer that no row records, and says of a recorded one whether this history holds its row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Unknown <==> acknowledged == Some(false),
        out is Recorded <==> acknowledged == Some(true),
))]
pub(super) fn judged(acknowledged: Option<bool>) -> Judged {
    match acknowledged {
        Some(false) => Judged::Unknown,
        Some(true) => Judged::Recorded,
        None => Judged::Waiting,
    }
}

/// Whether requests wait for a replay: only behind a writer that serves.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> serves == Some(true)))]
pub(super) fn is_foreground(serves: Option<bool>) -> bool {
    match serves {
        Some(serves) => serves,
        None => false,
    }
}

/// Without a frame to recheck, the installed prefix must end exactly at the sampled tip.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> head == tip))]
pub(super) fn tip_at_prefix(tip: u64, head: u64) -> bool { tip == head }

#[cfg(test)]
mod tip_tests {
    use super::*;

    #[test]
    fn neither_a_regression_nor_a_new_commit_confirms_the_prefix() {
        assert!(tip_at_prefix(8, 8));
        assert!(!tip_at_prefix(7, 8));
        assert!(!tip_at_prefix(9, 8));
    }
}

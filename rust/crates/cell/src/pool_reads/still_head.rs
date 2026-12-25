//! Whether the head that a followed replica showed was the database's newest when it was asked for. Verus area
//! `followed_head`.
//!
//! The replica answers its old prefix too after a successor fenced its segment, so what it shows proves nothing alone. The
//! caller asks a quorum afterwards, in a round of its own, and compares the head register with the version that the replica
//! opened at. A segment that still answers a round was never fenced before it, and a parked root changes only with a version.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the head register and the quorum round after the capture named.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Found {
    /// The database is awake in both. `answered`: the round was answered on the segment that the register names.
    Awake { answered: bool },
    /// The database is parked in both: at `recorded` in the register, at `answered` in the round.
    Parked { recorded: u64, answered: u64 },
    /// One names an awake database and the other a parked one, or the database has ended.
    Differs,
}

/// `opened` is the version of the head that the replica opened at, `now` the version read after the capture.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out ==> opened == now,
    out ==> !(found is Differs),
    out && found is Awake ==> found == (Found::Awake { answered: true }),
    out ==> (found matches Found::Parked { recorded, answered } ==> recorded == answered),
    !out ==> opened != now || found is Differs || found == (Found::Awake { answered: false }) || found is Parked,
))]
pub(super) fn still_head(opened: u64, now: u64, found: Found) -> bool {
    opened == now && match found {
        Found::Awake { answered } => answered,
        Found::Parked { recorded, answered } => recorded == answered,
        Found::Differs => false,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_captured_head_stands_only_while_nothing_moved() {
        assert!(still_head(4, 4, Found::Awake { answered: true }));
        assert!(still_head(4, 4, Found::Parked { recorded: 9, answered: 9 }));
        for (now, found) in [
            (5, Found::Awake { answered: true }),
            (4, Found::Awake { answered: false }),
            (4, Found::Parked { recorded: 9, answered: 10 }),
            (5, Found::Parked { recorded: 9, answered: 9 }),
            (4, Found::Differs),
        ] {
            assert!(!still_head(4, now, found));
        }
    }
}

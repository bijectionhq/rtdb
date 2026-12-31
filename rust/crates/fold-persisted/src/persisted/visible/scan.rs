//! How one key is gathered before and after the reader leaves the live segments.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Scan {
    Prefix,
    SettledPrefix,
    Closure,
    SettledClosure,
}

/// A full-history read keeps its newest-first prefix even when live versions leave holes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> from != i64::MIN || to != i64::MAX,
))]
pub(super) fn narrow(from: i64, to: i64) -> bool {
    from != i64::MIN || to != i64::MAX
}

impl Scan {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out <==> self == Scan::SettledPrefix || self == Scan::SettledClosure,
    ))]
    pub(super) fn settled(self) -> bool {
        matches!(self, Self::SettledPrefix | Self::SettledClosure)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out <==> self == Scan::Closure || self == Scan::SettledClosure,
    ))]
    pub(super) fn in_closure(self) -> bool {
        matches!(self, Self::Closure | Self::SettledClosure)
    }

    /// The live versions decide whether persisted pages are searched by recency or by valid time.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == Scan::SettledPrefix <==> self == Scan::SettledPrefix || self == Scan::SettledClosure,
        out == Scan::Closure <==> (self == Scan::Prefix || self == Scan::Closure)
            && (from != i64::MIN || to != i64::MAX),
        out != Scan::SettledClosure,
    ))]
    pub(super) fn persisted(self, from: i64, to: i64) -> Self {
        if self.settled() { Self::SettledPrefix }
        else if narrow(from, to) { Self::Closure }
        else { Self::Prefix }
    }

    /// Updating the coverage of the held events never changes the traversal.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out == Scan::SettledPrefix || out == Scan::SettledClosure) <==> settled,
        (out == Scan::Closure || out == Scan::SettledClosure) <==>
            self == Scan::Closure || self == Scan::SettledClosure,
    ))]
    pub(super) fn with_settlement(self, settled: bool) -> Self {
        match (self.in_closure(), settled) {
            (false, false) => Self::Prefix,
            (false, true) => Self::SettledPrefix,
            (true, false) => Self::Closure,
            (true, true) => Self::SettledClosure,
        }
    }
}

/// Whether one version alone settles the window from `from` up to `to`: an erase does, and so does a version valid over all of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> from < to && (erase || lower <= from && to <= upper),
))]
pub(super) fn covers(from: i64, to: i64, erase: bool, lower: i64, upper: i64) -> bool {
    from < to && (erase || lower <= from && to <= upper)
}

#[cfg(test)]
mod tests {
    use super::Scan;

    #[test]
    fn only_a_gap_in_a_narrow_window_enters_closure() {
        assert_eq!(Scan::Prefix.persisted(i64::MIN, i64::MAX), Scan::Prefix);
        for (from, to) in [(i64::MIN, 0), (0, i64::MAX), (0, 1)] {
            let path = Scan::Prefix.persisted(from, to);
            assert_eq!(path, Scan::Closure);
            assert_eq!(path.with_settlement(true), Scan::SettledClosure);
            assert_eq!(Scan::SettledPrefix.persisted(from, to), Scan::SettledPrefix);
        }
    }

    #[test]
    fn settlement_keeps_the_chosen_traversal() {
        for scan in [Scan::Prefix, Scan::SettledPrefix, Scan::Closure, Scan::SettledClosure] {
            for settled in [false, true] {
                let next = scan.with_settlement(settled);
                assert_eq!(next.settled(), settled);
                assert_eq!(next.in_closure(), scan.in_closure());
            }
        }
    }
}

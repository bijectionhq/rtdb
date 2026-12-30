//! The timing policy and checked startup authority for retiring erases.

use std::time::Duration;

use rtdb_value::error::{Anomaly, Result};

/// The service's maximum old-witness lifetime, maximum decision lease, and its skew allowance.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Windows {
    pub witness: Duration,
    pub decision: Duration,
    pub skew: Duration,
}

/// Checked startup authority for both retirement setters.
///
/// A retired entry takes its units and its rows out of every memory. That a unit stays refused and no erased row comes back then
/// rests on these conditions, and each one has its check:
/// - The receipt of the erase is settled, and the witness, decision and skew windows are over (`retire_through`,
///   `retirement::elapsed`).
/// - Older cursors, guards and restores are refused, since the entry that they would need is gone (`require_basis`,
///   `require_lineage_basis`, `ForkHistory::require_named_erases`).
/// - Each unit of the entry is in the runs before the entry goes, and an answer comes only from runs that
///   reach every retired entry (`HeldBy::ClosedUnits`, CLOSED-4, 8 and 12).
/// - An opening leaves rows of settled erases out only for a root that is proved to hold nothing of them
///   (`RootPastErases`). An opening from a recovery point takes them for missing.
/// - Whoever takes a new version asks `closes_one`. It never guesses: a unit is refused as
///   not known until the page was read, and the repeat finds the answer (CLOSED-13 to 19).
/// - `LineageErasures::closes_in_memory`, `closed_units` and `closes_dependency` are for readers of what stands, which each root
///   reflects before the entry goes. A new caller of them, or of `closes`, is refused by the shell `retirement-gate` until
///   somebody reads it.
/// - The rights and the guards of a write are judged before it is told of a unit (shells `erased-units`, `staged-publication`).
///
/// A recovery image is judged by its own closures alone (`birth_closures`), never by the runs. An image from before a retired erase
/// doesn't know of it. So whoever lets the erase of a family retire must bring that evidence to the image first.
///
/// Three of these are open (`OPEN_CONDITIONS`). Until each one is closed nothing gets this authority, and a start whose
/// configuration sets `domainStorage.eraseRetirement` is refused.
///
/// ```compile_fail,E0616
/// fn windows(enabled: rtdb_domain::erase_retirement::EnabledRetirement) { let _ = enabled.0; }
/// ```
#[derive(Clone, Copy, Debug)]
pub struct EnabledRetirement(Windows);

/// What has to be closed before an erase may retire. A row leaves by the commit that closes it, and by nothing else.
const OPEN_CONDITIONS: &[&str] = &[
    "that the receipt is settled and the witness, decision and skew windows are over is not proved yet",
    "that older cursors, guards and restores are refused is not proved yet",
    "a recovery image is judged by its own closures and never by the runs of closed units",
];

impl EnabledRetirement {
    pub fn authorize(windows: Windows) -> Result<Self> {
        match OPEN_CONDITIONS {
            [] => Ok(Self(windows)),
            open => Err(Anomaly::from_code(rtdb_value::errors::FORMAT_UNSUPPORTED, format!(
                "Erase retirement is not available yet. Remove domainStorage.eraseRetirement from the configuration. Still open: {}",
                open.join("; ")))),
        }
    }

    /// The authority for a test of the retirement itself, which [`Self::authorize`] does not give yet.
    #[cfg(any(test, feature = "test-support"))]
    pub fn for_test(windows: Windows) -> Self { Self(windows) }

    pub fn windows(self) -> Windows { self.0 }
}

#[cfg(test)]
mod tests {
    use super::{Duration, EnabledRetirement, Windows};

    #[test]
    fn open_conditions_refuse_retirement_even_with_zero_windows() {
        let windows = Windows { witness: Duration::ZERO, decision: Duration::ZERO, skew: Duration::ZERO };
        let refusal = EnabledRetirement::authorize(windows).unwrap_err();
        assert_eq!(refusal.code, rtdb_value::errors::FORMAT_UNSUPPORTED);
        assert_eq!(EnabledRetirement::for_test(windows).windows(), windows);
    }
}

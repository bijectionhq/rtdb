//! The next step that releases retained log, from seven facts of the log.
//!
//! `verification/verus/log_relief` mounts this file; the link area `log_relief` proves [`relief`]'s contract, `next_step`,
//! equal to Lean `RTDB.Writer.LogRelief.relief`, whose laws say that the path ends and what it releases.
//! A trim lets go of what the newest root covers, so a record above that root holds its bytes until another root covers it.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// One step of the relief path.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
// lean-link: log_relief
pub enum Relief {
    /// Upload and publish the pending cut.
    Publish,
    /// Cut the live rows, so that a root covers them.
    Cut,
    /// Publish a root over records that left no live row.
    Root,
    /// Archive what the newest root covers, and trim the log to it.
    Trim,
    /// Measure the evidence kept below the history floor. It releases no log, so it comes after every step that does, and
    /// [`relief`] never answers it.
    Measure,
}

/// A relief step that runs in the writer's turn and uploads nothing.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Release {
    Root,
    Trim,
    Measure,
}

/// Who carries a relief step out. The first two need the slot of a cut, and the cut's end closes the step.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReliefWork {
    Publish,
    Cut,
    Release(Release),
}

/// What the decision reads, with every byte comparison made.
#[derive(Clone, Copy)]
// lean-link: log_relief
pub struct LoadFacts {
    /// A record above the newest root is not upkeep.
    pub work: bool,
    /// The newest root covers records that the log still holds.
    pub trims: bool,
    /// A cut awaits its root.
    pub cut: bool,
    /// Some applied row is in no file.
    pub live: bool,
    /// An append was refused for want of space.
    pub noted: bool,
    /// The records above the newest root hold the bytes at which another root comes due.
    pub full: bool,
    /// They hold enough of the quota for an early root to help.
    pub share: bool,
    /// The whole log holds the bytes at which a root comes due.
    pub heavy: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The records above the newest root alone hold their share of the quota. Upkeep never comes due, however small the quota,
/// or the records of each root would call for the next one.
// lean-link: log_relief
pub open spec fn due(load: LoadFacts) -> bool { load.work && load.full }

/// An early root would release something.
// lean-link: log_relief
pub open spec fn worth(load: LoadFacts) -> bool { load.work && load.share }

// lean-link: log_relief = RTDB.Writer.LogRelief.relief
pub open spec fn next_step(load: LoadFacts) -> Option<Relief> {
    if load.cut {
        if load.noted || due(load) || load.trims { Some(Relief::Publish) } else { None }
    } else if load.trims && (load.noted || load.heavy) {
        Some(Relief::Trim)
    } else if due(load) || (load.noted && worth(load)) {
        if load.live { Some(Relief::Cut) } else { Some(Relief::Root) }
    } else {
        None
    }
}

} // verus!

/// The next step, or `None` when the log needs none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == next_step(load)))]
pub fn relief(load: LoadFacts) -> Option<Relief> {
    let due = load.work && load.full;
    if load.cut {
        // Another root would supersede this cut and discard its upload.
        return if load.noted || due || load.trims { Some(Relief::Publish) } else { None };
    }
    if load.trims && (load.noted || load.heavy) { return Some(Relief::Trim); }
    if due || (load.noted && load.work && load.share) {
        return if load.live { Some(Relief::Cut) } else { Some(Relief::Root) };
    }
    None
}

/// Who carries `step` out.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match step {
        Relief::Publish => ReliefWork::Publish,
        Relief::Cut => ReliefWork::Cut,
        Relief::Root => ReliefWork::Release(Release::Root),
        Relief::Trim => ReliefWork::Release(Release::Trim),
        Relief::Measure => ReliefWork::Release(Release::Measure),
    },
))]
pub fn relief_work(step: Relief) -> ReliefWork {
    match step {
        Relief::Publish => ReliefWork::Publish,
        Relief::Cut => ReliefWork::Cut,
        Relief::Root => ReliefWork::Release(Release::Root),
        Relief::Trim => ReliefWork::Release(Release::Trim),
        Relief::Measure => ReliefWork::Release(Release::Measure),
    }
}

/// Nothing is left that this writer could release.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!load.cut && !load.trims && !due(load) && !worth(load)),
))]
pub fn exhausted(load: LoadFacts) -> bool {
    !load.cut && !load.trims && !(load.work && (load.full || load.share))
}

/// Whether the pressure noted at `noted` retained bytes is over, with `retained` bytes held now.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (retained < noted || (!load.cut && !load.trims && !due(load) && !worth(load))),
))]
pub fn relieved(noted: u64, retained: u64, load: LoadFacts) -> bool {
    retained < noted || exhausted(load)
}

/// The bytes at which records come due for a root, in a log that may hold `quota` bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out >= 1, quota >= 4 ==> out == quota / 4))]
pub fn due_bytes(quota: u64) -> u64 {
    if quota >= 4 { quota / 4 } else { 1 }
}

/// Without a quota any work counts. Even a tiny quota needs a byte that no root covers.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match quota {
        None => true,
        Some(bytes) => uncovered > 0 && uncovered >= bytes / 16,
    }),
))]
// lean-link: log_relief = RTDB.Writer.LogRelief.hasShare
pub fn has_share(uncovered: u64, quota: Option<u64>) -> bool {
    match quota {
        None => true,
        Some(bytes) => uncovered != 0 && uncovered >= bytes / 16,
    }
}

/// A trim changes the lower endpoint of the count and a root changes its upper endpoint.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if saved_floor == floor && saved_end == end { Some(bytes) } else { None }),
))]
// lean-link: log_relief = RTDB.Writer.LogRelief.cachedBelow
pub fn cached_below(saved_floor: u64, saved_end: u64, bytes: u64, floor: u64, end: u64) -> Option<u64> {
    if floor != saved_floor || end != saved_end { None } else { Some(bytes) }
}

/// The bytes that no root covers. Covered bytes cannot make another root due.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        covered <= retained ==> out + covered == retained,
        covered > retained ==> out == 0,
))]
pub fn uncovered_bytes(retained: u64, covered: u64) -> u64 {
    if covered <= retained { retained - covered } else { 0 }
}

/// The same inclusive boundary governs watching the uncovered records, their root, and the trim.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (threshold matches Some(limit) && limit <= bytes),
))]
// lean-link: log_relief = RTDB.Writer.LogRelief.reachesDue
pub fn reaches_due(bytes: u64, threshold: Option<u64>) -> bool {
    match threshold {
        Some(limit) => bytes >= limit,
        None => false,
    }
}

/// Inspect the uncovered records for work whenever pressure or their size can call for a root.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (noted || (threshold matches Some(limit) && uncovered >= limit)),
))]
// lean-link: log_relief = RTDB.Writer.LogRelief.watchesUncovered
pub fn watches_uncovered(noted: bool, uncovered: u64, threshold: Option<u64>) -> bool {
    noted || reaches_due(uncovered, threshold)
}

/// Reuse both the deadline and the pause only for the same step, floor and published root.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if same_step && previous == current { Some(run) } else { None }),
))]
// lean-link: log_relief = RTDB.Writer.LogRelief.retryRun
pub fn retry_run<T>(
    run: T, same_step: bool, previous: (u64, Option<u64>), current: (u64, Option<u64>),
) -> Option<T> {
    if !same_step || previous.0 != current.0 { return None; }
    let unchanged = match (previous.1, current.1) {
        (None, None) => true,
        (Some(old), Some(new)) => old == new,
        (Some(_), None) | (None, Some(_)) => false,
    };
    if unchanged { Some(run) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (match previous { Some(first) => (first, false), None => (observed, true) }),
))]
pub(super) fn first_pressure<T>(previous: Option<T>, observed: T) -> (T, bool) {
    match previous {
        Some(first) => (first, false),
        None => (observed, true),
    }
}

//! The next step that releases retained log, from ten facts of the log.
//!
//! `verification/verus/log_relief` mounts this file; the link area `log_relief` proves [`relief`]'s contract, `next_step`,
//! equal to Lean `RTDB.Writer.LogRelief.relief`, whose laws say that the path ends and what it releases.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// One step of the relief path.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: log_relief
pub enum Relief {
    /// Upload and publish the pending cut.
    Publish,
    /// Cut the live rows, so their root is published before the roll.
    Cut,
    Roll,
    /// Drop the sealed segments a root covers.
    Drop,
    /// Append a Beacon to learn whether the keepers still lack space: only an append's answer says so.
    Probe,
    /// Measure the evidence kept below the history floor. It releases no log, so it comes after every step that does, and
    /// [`relief`] never answers it.
    Measure,
}

/// What the decision reads, with every byte comparison made.
#[derive(Clone, Copy)]
// lean-link: log_relief
pub struct LoadFacts {
    /// The active segment holds a record that is not upkeep.
    pub work: bool,
    /// A sealed segment is still retained below the active one.
    pub sealed: bool,
    /// A cut awaits its root.
    pub cut: bool,
    /// Some applied row is in no file.
    pub live: bool,
    /// The newest root covers the head at which pressure was noted.
    pub flushed: bool,
    /// Too few keepers have space left.
    pub crowded: bool,
    pub noted: bool,
    /// The active segment holds the bytes at which it comes due.
    pub full: bool,
    /// The active segment holds enough of the quota for an early roll to help.
    pub share: bool,
    /// The whole log holds the bytes at which one segment comes due.
    pub heavy: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: log_relief
pub open spec fn pressed(load: LoadFacts) -> bool { load.noted || load.crowded }

/// The segment alone holds its share of the quota. A segment of upkeep never comes due, however small the quota, or each
/// roll would call for the next.
// lean-link: log_relief
pub open spec fn due(load: LoadFacts) -> bool { load.work && load.full }

/// Rolling early would release something. Full keepers are filled by many small logs, so there any work counts.
// lean-link: log_relief
pub open spec fn worth(load: LoadFacts) -> bool { load.work && (load.crowded || load.share) }

// lean-link: log_relief = RTDB.Writer.LogRelief.relief
pub open spec fn next_step(load: LoadFacts) -> Option<Relief> {
    if load.cut {
        if pressed(load) || due(load) || load.sealed { Some(Relief::Publish) } else { None }
    } else if pressed(load) && (due(load) || worth(load)) && load.live && !load.flushed {
        Some(Relief::Cut)
    } else if due(load) {
        Some(Relief::Roll)
    } else if load.sealed && (pressed(load) || load.heavy) {
        Some(Relief::Drop)
    } else if pressed(load) && worth(load) {
        Some(Relief::Roll)
    } else if load.crowded {
        Some(Relief::Probe)
    } else {
        None
    }
}

} // verus!

/// The next step, or `None` when the log needs none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == next_step(load)))]
pub fn relief(load: LoadFacts) -> Option<Relief> {
    let pressed = load.noted || load.crowded;
    let due = load.work && load.full;
    let early = pressed && load.work && (load.crowded || load.share);
    if load.cut {
        // A roll would supersede this cut and discard its upload, and its root may be what the drop needs.
        return if pressed || due || load.sealed { Some(Relief::Publish) } else { None };
    }
    if pressed && (due || early) && load.live && !load.flushed { return Some(Relief::Cut); }
    if due { return Some(Relief::Roll); }
    if load.sealed && (pressed || load.heavy) { return Some(Relief::Drop); }
    if early { return Some(Relief::Roll); }
    if load.crowded { Some(Relief::Probe) } else { None }
}

/// Nothing is left that this writer could release.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!load.cut && !load.sealed && !due(load) && !worth(load)),
))]
pub fn exhausted(load: LoadFacts) -> bool {
    !load.cut && !load.sealed && !(load.work && (load.full || load.crowded || load.share))
}

/// Whether the pressure noted at `noted` retained bytes is over, with `retained` bytes held now. Full keepers keep it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!load.crowded && (retained < noted || (!load.cut && !load.sealed && !due(load) && !worth(load)))),
))]
pub fn relieved(noted: u64, retained: u64, load: LoadFacts) -> bool {
    !load.crowded && (retained < noted || exhausted(load))
}

/// Whether the question of a quiet writer goes ahead of the step the log asks for. `due` says that its time has come.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (asked is None || (asked == Some(Relief::Measure) && due)),
))]
pub fn quiet_probe_goes(asked: Option<Relief>, due: bool) -> bool {
    match asked {
        None => true,
        Some(Relief::Measure) => due,
        Some(_) => false,
    }
}

/// Without a quota any work counts. Even a tiny quota needs a nonempty segment.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match quota {
        None => true,
        Some(bytes) => segment > 0 && segment >= bytes / 16,
    }),
))]
// lean-link: log_relief = RTDB.Writer.LogRelief.hasShare
pub fn has_share(segment: u64, quota: Option<u64>) -> bool {
    match quota {
        None => true,
        Some(bytes) => segment != 0 && segment >= bytes / 16,
    }
}

/// Looking past the pending cut does not establish that the newest live rows were flushed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == next_step(LoadFacts { cut: load.cut && !after_cut, ..load }),
))]
pub fn projected_relief(load: LoadFacts, after_cut: bool) -> Option<Relief> {
    if after_cut {
        relief(LoadFacts { cut: false, ..load })
    } else {
        relief(load)
    }
}

/// A drop changes the lower endpoint of the count and a roll changes its upper endpoint.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if saved_floor == floor && saved_base == base { Some(bytes) } else { None }),
))]
// lean-link: log_relief = RTDB.Writer.LogRelief.cachedBelow
pub fn cached_below(saved_floor: u64, saved_base: u64, bytes: u64, floor: u64, base: u64) -> Option<u64> {
    if floor != saved_floor || base != saved_base { None } else { Some(bytes) }
}

/// Retained bytes below the active base cannot make the active segment due.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        below <= retained ==> out + below == retained,
        below > retained ==> out == 0,
))]
pub fn segment_bytes(retained: u64, below: u64) -> u64 {
    if below <= retained { retained - below } else { 0 }
}

/// The same inclusive boundary governs watching a segment, rolling it, and dropping sealed bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (threshold matches Some(limit) && limit <= bytes),
))]
// lean-link: log_relief = RTDB.Writer.LogRelief.reachesRoll
pub fn reaches_roll(bytes: u64, threshold: Option<u64>) -> bool {
    match threshold {
        Some(limit) => bytes >= limit,
        None => false,
    }
}

/// Inspect the active segment for work whenever pressure or its own size can call for a roll.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (noted || (threshold matches Some(limit) && segment >= limit)),
))]
// lean-link: log_relief = RTDB.Writer.LogRelief.watchesSegment
pub fn watches_segment(noted: bool, segment: u64, threshold: Option<u64>) -> bool {
    noted || reaches_roll(segment, threshold)
}

/// Reuse both the deadline and the pause only for the same step, segment, floor and published root.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if same_step && previous == current { Some(run) } else { None }),
))]
// lean-link: log_relief = RTDB.Writer.LogRelief.retryRun
pub fn retry_run<T>(
    run: T, same_step: bool, previous: (u64, u64, Option<u64>), current: (u64, u64, Option<u64>),
) -> Option<T> {
    if !same_step || previous.0 != current.0 || previous.1 != current.1 { return None; }
    let unchanged = match (previous.2, current.2) {
        (None, None) => true,
        (Some(old), Some(new)) => old == new,
        (Some(_), None) | (None, Some(_)) => false,
    };
    if unchanged { Some(run) } else { None }
}

/// A projected roll blocks starting another cut only once its retry deadline has arrived.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (step == Relief::Roll && elapsed),
))]
// lean-link: log_relief = RTDB.Writer.LogRelief.rollReady
pub fn roll_ready(step: Relief, elapsed: bool) -> bool {
    matches!(step, Relief::Roll) && elapsed
}

/// Pressure remains uncovered until a published root reaches the noted head.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match noted {
        None => true,
        Some(head) => published matches Some(at) && head <= at,
    }),
))]
// lean-link: log_relief = RTDB.Writer.LogRelief.pressureFlushed
pub fn pressure_flushed(noted: Option<u64>, published: Option<u64>) -> bool {
    match (noted, published) {
        (None, _) => true,
        (Some(head), Some(at)) => at >= head,
        (Some(_), None) => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (sealed || active_work),
))]
pub(super) fn quiet_work(sealed: bool, active_work: bool) -> bool {
    sealed || active_work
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

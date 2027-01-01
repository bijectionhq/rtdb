//! What the output of a merge carries, and which events and histories the merge has to look at together.
//!
//! `verification/verus/w33_c09_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Only a merge that drops no history needs the predecessors of its rows from outside its inputs.
pub(super) open spec fn predecessors(paired: bool, pruning: bool) -> bool { paired && !pruning }

/// A merge that deals rows by date, or drops some, can part an erase from the events of its time.
pub(super) open spec fn parts_erases(dated: bool, pruning: bool) -> bool { dated || pruning }

}

/// Whether the output has the column of retry horizons: always for the receipts table, and wherever an input has it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> receipts || recorded))]
pub(super) fn keeps_retry_horizons(receipts: bool, recorded: bool) -> bool {
    receipts || recorded
}

/// Whether the merge reads what the snapshot holds of its rows. `paired`: an index retracts an entry by the version before.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> predecessors(paired, pruning)))]
pub(super) fn resolves_predecessors(paired: bool, pruning: bool) -> bool {
    paired && !pruning
}

/// Whether a pruning merge reads what the archive holds of its rows. Where nothing is retracted or archived, it has nothing to ask.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (paired && pruning && archived),
        out ==> !predecessors(paired, pruning),
))]
pub(super) fn reads_archive(paired: bool, pruning: bool, archived: bool) -> bool {
    paired && pruning && archived
}

/// Whether the merge notes the time of each erase, to keep an erase that shares its time with another event.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> parts_erases(dated, pruning)))]
pub(super) fn notes_erase_times(dated: bool, pruning: bool) -> bool {
    dated || pruning
}

/// Whether an erase shares its time. The erase itself is one of the `events`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> events >= 2))]
pub(super) fn is_shared_time(events: usize) -> bool {
    events > 1
}

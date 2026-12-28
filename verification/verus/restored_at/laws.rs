// What the readers of a restore rely on (`rtdb_fold_persisted::history::restore`, `rtdb_tx::log_entry`).
use crate::{interval::RestoreLink, restored_at::{cap_time, restored}};
use rtdb_value::{database::Version, timestamp::Timestamp};
use vstd::prelude::*;

verus! {

/// The link that the fold gives a restore is the link that its frame signs. The frame signs no time where the restore keeps
/// no batch, and `RestoredControlFields::valid` admits a canonical link alone.
fn the_fold_keeps_the_restore_that_the_frame_signs(
    position: u64, cap: Timestamp, at: u64, scoped: Option<Option<i64>>, commit: Option<Timestamp>,
) {
    let time = if position == 0 { None } else { cap_time(cap.0, scoped) };
    let signed = RestoreLink {
        cap: Version(position), cap_time: match time { Some(time) => Some(Timestamp(time)), None => None },
        marker: Version(at), marker_commit: commit,
    };
    let kept = restored(position, cap, at, scoped).link(commit);
    assert(signed.canonical() ==> kept == signed);
}

/// A scope that recorded no time hides the cap of the record: the reader is told no time.
fn a_scope_without_a_time_keeps_no_time(position: u64, cap: Timestamp, at: u64) {
    let told = restored(position, cap, at, Some(None)).cap_time_micros();
    assert(told is None);
}

}

//! The time that a restore goes back to: what its frame signs, and what the fold of its record keeps.
//!
//! A restore of a scope names the time of the cut that survived. Any other goes back to the cap of its record. Both the
//! signed fields and the fold ask here. `verification/verus/restored_at` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_value::timestamp::Timestamp;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::interval::RestoreMark;

#[cfg(verus_keep_ghost)]
verus! {

/// `scoped` is what a scope recorded of its cut, `None` for a restore without a scope. The least time stands for no time.
pub closed spec fn goes_back_to(cap: i64, scoped: Option<Option<i64>>) -> Option<i64> {
    match scoped {
        Some(cut) => cut,
        None => if cap == i64::MIN { None } else { Some(cap) },
    }
}

} // verus!

/// The time that the frame of a restore signs, where the restore keeps a batch.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == goes_back_to(cap, scoped)))]
pub fn cap_time(cap: i64, scoped: Option<Option<i64>>) -> Option<i64> {
    match scoped {
        Some(cut) => cut,
        None if cap == i64::MIN => None,
        None => Some(cap),
    }
}

/// What the fold of the record at `at` keeps of a restore to the batch at `position`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.position == position && out.at == at,
    out.cap.0 == match goes_back_to(cap.0, scoped) { Some(time) => time, None => i64::MIN },
))]
pub fn restored(position: u64, cap: Timestamp, at: u64, scoped: Option<Option<i64>>) -> RestoreMark {
    let cap = match cap_time(cap.0, scoped) {
        Some(time) => Timestamp(time),
        None => Timestamp(i64::MIN),
    };
    RestoreMark { position, cap, at }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_scope_names_the_time_and_a_plain_restore_its_cap() {
        let time = |scoped| restored(3, Timestamp(300), 9, scoped).cap_time_micros();
        assert_eq!((time(None), time(Some(Some(40))), time(Some(None))), (Some(300), Some(40), None));
        assert_eq!((cap_time(300, None), cap_time(300, Some(Some(40))), cap_time(300, Some(None))), (Some(300), Some(40), None));
        assert_eq!(cap_time(i64::MIN, None), None);
    }
}

//! Whether a restore goes back: to a batch below the head it restores, by a record that comes after everything on the line.
//!
//! The restore undoes the versions between its batch and its record. So the record lies above the head, or a batch that it
//! undoes stays readable. The writer asks before it stores the record and each reader asks when it folds it, and both ask
//! here. The Verus area `restore_cut` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_value::timestamp::Timestamp;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a restore says of itself.
#[derive(Clone, Copy)]
pub struct RestoreCut {
    /// The batch that it goes back to, and the system time it reads at.
    pub position: u64,
    pub cap: Timestamp,
    /// The version of its record, and when that commits. Only a synthetic birth has no commit time.
    pub at: u64,
    pub commit: Option<Timestamp>,
}

/// The line that a restore meets.
#[derive(Clone, Copy)]
pub struct Folded {
    pub position: u64,
    pub time: Timestamp,
    /// When the last restore of the line committed.
    pub last_restore: Option<Timestamp>,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn later(commit: Option<Timestamp>, than: Option<Timestamp>) -> bool {
    match (commit, than) {
        (Some(commit), Some(than)) => than.0 < commit.0,
        _ => true,
    }
}

impl RestoreCut {
    pub open spec fn back(self, head: Folded) -> bool {
        &&& self.position < self.at
        &&& head.position < self.at
        &&& self.cap.0 <= head.time.0
        &&& later(self.commit, Some(head.time))
        &&& later(self.commit, head.last_restore)
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == later(commit, than)))]
fn commits_after(commit: Option<Timestamp>, than: Option<Timestamp>) -> bool {
    match (commit, than) {
        (Some(commit), Some(than)) => than.0 < commit.0,
        _ => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RestoreCut {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.back(head)))]
    pub fn goes_back(self, head: Folded) -> bool {
        self.position < self.at && head.position < self.at && self.cap.0 <= head.time.0
            && commits_after(self.commit, Some(head.time)) && commits_after(self.commit, head.last_restore)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_restore_record_comes_after_the_whole_line() {
        let time = Timestamp;
        let restore = RestoreCut { position: 3, cap: time(300), at: 10, commit: Some(time(1_000)) };
        let head = Folded { position: 9, time: time(900), last_restore: Some(time(950)) };
        assert!(restore.goes_back(head));
        assert!(RestoreCut { commit: None, ..restore }.goes_back(head), "a synthetic birth has no commit time");
        for (restore, head) in [
            (restore, Folded { position: 10, ..head }),
            (RestoreCut { position: 10, ..restore }, head),
            (RestoreCut { cap: time(901), ..restore }, head),
            (RestoreCut { commit: Some(time(900)), ..restore }, Folded { last_restore: None, ..head }),
            (RestoreCut { commit: Some(time(950)), ..restore }, head),
        ] {
            assert!(!restore.goes_back(head));
        }
    }
}

//! Whether a writer that opens goes on from the prefix its reader already replayed.
//!
//! `verification/verus/warm_prefix` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The prefix a reader replayed: the cut of the image it opened, its last position and that record's epoch.
#[derive(Clone, Copy)]
pub(super) struct Warm {
    pub image: Option<u64>,
    pub head: u64,
    pub epoch: u64,
}

/// The log the writer won: where its root ends, its last position and the writer's epoch.
#[derive(Clone, Copy)]
pub(super) struct WonLog {
    pub opened: u64,
    pub through: u64,
    pub epoch: u64,
}

/// How a prefix that opened another root relates to the won root.
#[derive(Clone, Copy)]
pub(super) struct Branch {
    /// The prefix replayed records of its own.
    pub replayed: bool,
    /// Either root still owes an inherited erase.
    pub owes: bool,
    pub same_depth: bool,
    /// The won root ends where its publication does.
    pub ends_at_publication: bool,
    /// The prefix applied the publication of the won root.
    pub applied: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The prefix covers the won root and holds nothing past the won log or of a later writer.
pub(super) open spec fn fits(warm: Warm, won: WonLog) -> bool {
    warm.image matches Some(image) && image <= won.opened && won.opened <= warm.head && warm.head <= won.through
        && warm.epoch <= won.epoch
}

pub(super) open spec fn follows(branch: Branch) -> bool {
    branch.replayed && !branch.owes && branch.same_depth && branch.ends_at_publication && branch.applied
}

} // verus!

/// `same_root` says that the prefix opened the won root itself. `branch` is `None` where the two roots cannot be compared.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (fits(warm, won) && (same_root || (branch matches Some(branch) && follows(branch)))),
))]
pub(super) fn reusable(warm: Warm, won: WonLog, same_root: bool, branch: Option<Branch>) -> bool {
    let Some(image) = warm.image else { return false };
    if image > won.opened || warm.head < won.opened || warm.head > won.through || warm.epoch > won.epoch {
        return false;
    }
    if same_root { return true; }
    match branch {
        Some(branch) => branch.replayed && !branch.owes && branch.same_depth && branch.ends_at_publication && branch.applied,
        None => false,
    }
}

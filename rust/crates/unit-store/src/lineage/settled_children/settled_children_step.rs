//! When a successor no longer needs the log of the database that ended.
//!
//! `verification/verus/w39_c03_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the records of one successor show.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct ChildShown {
    /// The newest cut that a covered root of the successor's own register holds. A pending root covers nothing.
    pub own_root: Option<u64>,
    /// The disposal of the successor was admitted, or its birth was refused for good.
    pub disposed: bool,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for ChildShown {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.own_root is None, !out.disposed))]
    fn default() -> Self {
        Self { own_root: None, disposed: false }
    }
}

/// How one successor stands to the log that ended.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ChildStanding {
    OwnRoot { through: u64 },
    Disposed,
    /// The successor may still need the log, or nobody could read its records.
    Unsettled,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Whether the records show that the successor reads the log no more. Records that nobody could read show nothing.
pub open spec fn settled(shown: Option<ChildShown>) -> bool {
    shown matches Some(seen) && (seen.disposed || seen.own_root is Some)
}

}

/// `shown` is `None` where nobody could read the records of the successor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Unsettled <==> !settled(shown),
    out is Disposed <==> (shown matches Some(seen) && seen.disposed),
    out matches ChildStanding::OwnRoot { through } ==> (shown matches Some(seen) && seen.own_root == Some(through)),
))]
pub(super) fn standing(shown: Option<ChildShown>) -> ChildStanding {
    match shown {
        Some(ChildShown { disposed: true, own_root: _ }) => ChildStanding::Disposed,
        Some(ChildShown { disposed: false, own_root: Some(through) }) => ChildStanding::OwnRoot { through },
        Some(ChildShown { disposed: false, own_root: None }) | None => ChildStanding::Unsettled,
    }
}

#![allow(unexpected_cfgs)]
//! Which rights a write needs, from what it does and the path that it takes.
//!
//! An erase needs Erase, any other effect needs Write, and a write whose answer depends on stored rows that its caller
//! did not supply needs Read. The two exceptions belong to a path and stand in [`write_needs`].

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The path by which a write reaches its database.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub enum WritePath {
    /// Native Transact, which names its effects. One without effects only validates.
    Native,
    /// A session's SQL and document operations, which the session resolves to effects.
    Session,
    /// Typed Submit, which names its effects.
    Typed,
}

/// What a write does, as far as its rights depend on it.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub struct WriteUse {
    /// An effect of either branch erases.
    pub erases: bool,
    /// An effect of either branch does something else.
    pub writes: bool,
    /// The resolution or the decision reads stored rows that the caller did not supply.
    pub reads: bool,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl WriteUse {
    /// What a write can do whose statements are not known when it opens: anything but an erase. The client can also read
    /// through it. An erase is judged at the statement that asks for it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (WriteUse { erases: false, writes: true, reads: true })))]
    pub fn unknown() -> Self { Self { erases: false, writes: true, reads: true } }
}

/// The rights that a write needs, all of them.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) struct WriteNeeds {
    pub(super) erase: bool,
    pub(super) write: bool,
    pub(super) read: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn needs(path: WritePath, used: WriteUse) -> WriteNeeds {
    WriteNeeds {
        erase: used.erases,
        write: used.writes || path is Session,
        read: used.reads || (path is Native && !used.erases && !used.writes),
    }
}

}

/// The rights that a write needs on its path. A session always needs Write, so its erase needs Write beside Erase.
/// A native transaction without effects needs Read, because it only validates.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == needs(path, used)))]
pub(super) fn write_needs(path: WritePath, used: WriteUse) -> WriteNeeds {
    WriteNeeds {
        erase: used.erases,
        write: used.writes || matches!(path, WritePath::Session),
        read: used.reads || (matches!(path, WritePath::Native) && !used.erases && !used.writes),
    }
}
